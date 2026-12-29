"""Encrypted credential persistence backed by the Nullion runtime database."""

from __future__ import annotations

from nullion.secure_storage import KEY_STORAGE_ENV, KeyStorageError
from nullion.sqlite_connections import sqlite_connection

import base64
import json
import logging
import os
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Mapping
from urllib.parse import urlsplit

from cryptography.fernet import Fernet, InvalidToken

from nullion.secure_storage import (
    KeyStorageError, database_key_storage, load_or_create_fernet_key, read_fernet_key, saved_key_storage,
)


DEFAULT_NULLION_HOME = Path.home() / ".nullion"
DEFAULT_CREDENTIALS_DB_PATH = DEFAULT_NULLION_HOME / "runtime.db"
DEFAULT_CREDENTIALS_KEY_PATH = DEFAULT_NULLION_HOME / "credentials.key"
KEYCHAIN_SERVICE = "Nullion Credentials Key"
KEYCHAIN_ACCOUNT = "credentials"
_ROW_ID = "default"
logger = logging.getLogger(__name__)
_DDL = """
CREATE TABLE IF NOT EXISTS encrypted_credentials (
    credential_id TEXT PRIMARY KEY,
    payload       TEXT NOT NULL,
    updated_at    TEXT NOT NULL
);
"""

_PROVIDER_KEY_ENV_NAMES: dict[str, tuple[str, ...]] = {
    "openai": ("NULLION_OPENAI_API_KEY", "OPENAI_API_KEY"),
    "anthropic": ("NULLION_ANTHROPIC_API_KEY", "ANTHROPIC_API_KEY"),
    "openrouter": ("NULLION_OPENROUTER_API_KEY", "OPENROUTER_API_KEY"),
    "gemini": ("NULLION_GEMINI_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY"),
    "groq": ("NULLION_GROQ_API_KEY", "GROQ_API_KEY"),
    "mistral": ("NULLION_MISTRAL_API_KEY", "MISTRAL_API_KEY"),
    "deepseek": ("NULLION_DEEPSEEK_API_KEY", "DEEPSEEK_API_KEY"),
    "xai": ("NULLION_XAI_API_KEY", "XAI_API_KEY"),
    "together": ("NULLION_TOGETHER_API_KEY", "TOGETHER_API_KEY"),
    "ollama": ("NULLION_OLLAMA_API_KEY", "OLLAMA_API_KEY"),
}


def _credentials_db_path() -> Path:
    explicit = os.environ.get("NULLION_CREDENTIALS_DB_PATH") or os.environ.get("NULLION_CHECKPOINT_PATH")
    if explicit:
        return Path(explicit).expanduser()
    return DEFAULT_CREDENTIALS_DB_PATH


def _credentials_key_path(db_path: Path, env_values: Mapping[str, str] = {}) -> Path:
    explicit = os.environ.get("NULLION_CREDENTIALS_KEY_PATH") or env_values.get("NULLION_CREDENTIALS_KEY_PATH")
    if explicit:
        return Path(explicit).expanduser()
    if db_path.parent != DEFAULT_NULLION_HOME:
        return db_path.with_name("credentials.key")
    return DEFAULT_CREDENTIALS_KEY_PATH


def saved_key(db_path: Path, env_path: Path | None = None) -> dict[str, Any]:
    """Where the key of these credentials is, for secure_storage.

    With ``env_path``, choices that are only in this settings file count too. It is opened before they reach the process.
    """
    from nullion.config import _read_env_lines

    env_values = _read_env_lines(env_path) if env_path is not None else {}
    return dict(
        local_key_path=_credentials_key_path(db_path, env_values),
        storage=(os.environ.get(KEY_STORAGE_ENV) or env_values.get(KEY_STORAGE_ENV)
                 or database_key_storage(db_path, DEFAULT_NULLION_HOME)),
        keychain_service=KEYCHAIN_SERVICE,
        keychain_account=KEYCHAIN_ACCOUNT,
        encrypted_sample=lambda: _encrypted_sample(db_path) or _settings_sample(db_path),
    )


def _cipher_for(db_path: Path, env_path: Path | None = None) -> Fernet:
    return Fernet(load_or_create_fernet_key(**saved_key(db_path, env_path)))


def _settings_sample(db_path: Path) -> str | None:
    """The settings file's secrets need the same key."""
    from nullion.env_secrets import encrypted_file

    try:
        return encrypted_file(db_path.with_name(".env")).read_text(encoding="ascii")
    except FileNotFoundError:
        return None


def _encrypted_sample(db_path: Path) -> str | None:
    if not db_path.exists():
        return None
    with sqlite_connection(db_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=10) as conn:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'encrypted_credentials'").fetchone():
            return None
        row = conn.execute("SELECT payload FROM encrypted_credentials WHERE credential_id = ?", (_ROW_ID,)).fetchone()
        return row[0] if row else None


class CredentialsUnreadable(KeyStorageError, InvalidToken):
    """Saved keys may exist, but they can't be read now, or the current key does not open them."""


def require_readable_credentials(db_path: Path | None = None) -> None:
    """Tell a sign-in that cannot be opened from one that was never saved."""
    row = encrypted_credential_row(_credentials_db_path() if db_path is None else db_path)
    if row is not None and row.decrypt() is None:
        raise CredentialsUnreadable("The saved keys and sign-ins can't be opened with the current key. "
                                    "Nothing was changed. Put the old key back, or sign in again.")


def _set_aside_unreadable_row(conn, cipher) -> None:
    """Keep a row that does not open under another name, so that a new sign-in can be saved."""
    row = conn.execute("SELECT payload FROM encrypted_credentials WHERE credential_id = ?", (_ROW_ID,)).fetchone()
    try:
        if row is not None:
            _decode_payload(cipher, row)
    except (InvalidToken, ValueError):
        logger.error("The saved keys and sign-ins can't be opened. They were set aside, not deleted.")
        conn.execute("UPDATE encrypted_credentials SET credential_id = ? WHERE credential_id = ?",
                     (f"{_ROW_ID}:unreadable:{datetime.now(UTC).isoformat()}", _ROW_ID))


def set_aside_unreadable_row(db_path: Path) -> None:
    if encrypted_credential_row(db_path) is None:
        return
    cipher = _cipher_for(db_path)
    with sqlite_connection(str(db_path), timeout=10) as conn:
        conn.execute("BEGIN IMMEDIATE")
        _set_aside_unreadable_row(conn, cipher)


def _first_env_value(env: Mapping[str, str], *names: str) -> str:
    for name in names:
        value = str(env.get(name) or "").strip()
        if value:
            return value
    return ""


def _first_csv_value(value: str) -> str:
    return next((part.strip() for part in str(value or "").split(",") if part.strip()), "")


def _merge_credentials(
    base: dict[str, Any] | None,
    incoming: dict[str, Any],
    *,
    overwrite: bool = False,
) -> dict[str, Any]:
    if not base:
        return dict(incoming)
    merged = dict(base)
    for key, value in incoming.items():
        if value in ("", None):
            continue
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            nested = dict(merged[key])
            if overwrite:
                nested.update(value)
            else:
                for nested_key, nested_value in value.items():
                    nested.setdefault(nested_key, nested_value)
            merged[key] = nested
        elif overwrite or key not in merged or merged.get(key) in ("", None):
            merged[key] = value
    return merged


def _normalized_provider(value: object) -> str:
    return str(value or "").strip().lower()


MODEL_SETUP_ERRORS = {
    "openai_key_invalid": (
        "The saved OpenAI API key isn't valid: OpenAI keys start with \"sk-\". "
        "Enter a valid key under Settings → Model. To use your ChatGPT sign-in instead, "
        "choose Codex as the provider."
    ),
    "codex_sign_in_failed": (
        "Nullion couldn't use your Codex sign-in. Sign in again with Re-authenticate under "
        "Settings → Model, or run `nullion-auth --reauth codex`. To use an OpenAI API key instead, "
        "choose OpenAI as the provider under Settings → Model."
    ),
}


def _token_part(token: object, index: int) -> Any:
    try:
        part = str(token).strip().split(".")[index]
        return json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))
    except Exception:
        return None


def chatgpt_account_id(token: object) -> str | None:
    """Return the ChatGPT account named inside a Codex sign-in token, if it is one."""
    try:
        return _token_part(token, 1)["https://api.openai.com/auth"]["chatgpt_account_id"] or None
    except Exception:
        return None


def _is_signed_token(key: str) -> bool:
    """OpenAI also issues short-lived access tokens (workload identity) that work in place of a key."""
    header = _token_part(key, 0)
    return key.count(".") == 2 and isinstance(header, dict) and isinstance(header.get("alg"), str)


def resolved_model_provider(provider: str | None, api_key: object) -> str | None:
    """Recognize older installs that saved a ChatGPT sign-in under ``openai``.

    Only the token itself proves that sign-in. Any other key stays with the
    provider the user chose, even when a Codex sign-in is also saved.
    """
    if _normalized_provider(provider) == "openai" and chatgpt_account_id(api_key):
        return "codex"
    return provider


def openai_key_error(provider: object, api_key: object, base_url: object = None) -> str | None:
    """Explain a key that OpenAI's own service cannot accept. Other endpoints set their own format."""
    key = str(api_key or "").strip()
    if _normalized_provider(provider) != "openai" or not key or key.startswith("sk-") or (
            _is_signed_token(key) and not chatgpt_account_id(key)):
        return None
    endpoint = str(base_url or "").strip()
    try:
        host = urlsplit(endpoint).hostname
    except ValueError:
        host = None
    if endpoint and host != "api.openai.com":
        return None
    return MODEL_SETUP_ERRORS["openai_key_invalid"]


def model_setup_failure(model: object) -> str | None:
    """Name why the chosen provider produced no model client, as a key of MODEL_SETUP_ERRORS."""
    provider = getattr(model, "provider", None)
    if openai_key_error(provider, getattr(model, "openai_api_key", None), getattr(model, "openai_base_url", None)):
        return "openai_key_invalid"
    if _normalized_provider(provider) == "codex" and str(getattr(model, "openai_model", None) or "").strip():
        return "codex_sign_in_failed"
    return None


def model_setup_error(model: object) -> str | None:
    return MODEL_SETUP_ERRORS.get(model_setup_failure(model) or "")


def stored_provider_base_url(credentials: Mapping[str, Any], provider: object) -> str | None:
    return stored_provider_value(credentials, provider, "base_urls", "base_url")


def stored_provider_value(credentials, provider, collection, legacy):
    """Only the active provider owns legacy single-provider settings."""
    name = _normalized_provider(provider)
    values = credentials.get(collection)
    value = values.get(name) if name and isinstance(values, Mapping) else None
    if not isinstance(value, str) or not value.strip():
        value = credentials.get(legacy) if name == _normalized_provider(credentials.get("provider")) else None
    return value.strip() if isinstance(value, str) and value.strip() else None


def _normalize_credential_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """Expand legacy single-provider fields into provider-specific maps.

    Older installs stored one active provider as ``provider/api_key/model``.
    The settings UI now lets users keep multiple providers configured, so a
    migration must preserve the legacy active provider before any later env
    import changes the active provider.
    """
    normalized = dict(payload)
    provider = _normalized_provider(normalized.get("provider"))
    if provider:
        normalized["provider"] = provider

    keys = normalized.get("keys")
    keys_map = dict(keys) if isinstance(keys, dict) else {}
    api_key = str(normalized.get("api_key") or "").strip()
    if provider and api_key and api_key != "none":
        keys_map.setdefault(provider, api_key)
    if keys_map:
        normalized["keys"] = keys_map

    models = normalized.get("models")
    models_map = dict(models) if isinstance(models, dict) else {}
    model = str(normalized.get("model") or "").strip()
    if provider and model:
        models_map.setdefault(provider, model)
    if models_map:
        normalized["models"] = models_map

    return normalized


def _source_credentials_preserved(source: dict[str, Any], loaded: dict[str, Any] | None) -> bool:
    if not isinstance(loaded, dict):
        return False
    normalized = _normalize_credential_payload(source)
    provider = _normalized_provider(normalized.get("provider"))
    loaded_keys = loaded.get("keys")
    loaded_keys_map = loaded_keys if isinstance(loaded_keys, dict) else {}
    source_keys = normalized.get("keys")
    if isinstance(source_keys, dict):
        for key, value in source_keys.items():
            if value not in ("", None) and loaded_keys_map.get(key) != value:
                return False

    source_models = normalized.get("models")
    loaded_models = loaded.get("models")
    loaded_models_map = loaded_models if isinstance(loaded_models, dict) else {}
    if isinstance(source_models, dict):
        for key, value in source_models.items():
            if value not in ("", None) and loaded_models_map.get(key) != value:
                return False

    api_key = str(normalized.get("api_key") or "").strip()
    if provider and api_key and api_key != "none":
        if loaded_keys_map.get(provider) != api_key:
            return False

    for key in ("refresh_token", "access_token", "id_token"):
        value = normalized.get(key)
        if value not in ("", None) and loaded.get(key) != value:
            return False
    return True


def _store_payload(conn, cipher, creds):
    payload = cipher.encrypt(json.dumps(creds, sort_keys=True).encode()).decode("ascii")
    conn.execute("INSERT OR REPLACE INTO encrypted_credentials (credential_id, payload, updated_at) VALUES (?, ?, ?)",
                 (_ROW_ID, payload, datetime.now(UTC).isoformat()))


def _decode_payload(cipher, row):
    data = json.loads(cipher.decrypt(str(row[0]).encode("ascii")))
    if not isinstance(data, dict):
        raise ValueError("Invalid credential payload")
    return data


def _merge_encrypted_row(target: Path, merge) -> dict[str, Any]:
    """Read and merge under one SQLite writer lock. Never replace an unreadable row."""
    target.parent.mkdir(parents=True, exist_ok=True)
    cipher = _cipher_for(target)
    with sqlite_connection(str(target), timeout=10) as conn:
        conn.executescript(_DDL)
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT payload FROM encrypted_credentials WHERE credential_id = ?", (_ROW_ID,)).fetchone()
        try:
            current = _decode_payload(cipher, row) if row is not None else {}
        except InvalidToken as exc:
            raise CredentialsUnreadable("The saved keys and sign-ins can't be opened with the current key. "
                                        "Nothing was changed. Put the old key back, or sign in again.") from exc
        updated = merge(current)
        _store_payload(conn, cipher, updated)
    return updated


def update_credentials(path: Path, change) -> None:
    target = path.with_name("runtime.db")
    if path.exists():
        migrate_credentials_json_to_db(path, db_path=target)

    def apply(current):
        change(current)
        return current

    _merge_encrypted_row(target, apply)


def _apply_changes(current: dict[str, Any], before: Mapping[str, Any], after: Mapping[str, Any]) -> dict[str, Any]:
    """Put what changed between ``before`` and ``after`` into ``current``, at every depth."""
    for name in before.keys() - after.keys():
        current.pop(name, None)
    for name, value in after.items():
        if name in before and before[name] == value:
            continue
        if isinstance(value, dict) and isinstance(current.get(name), dict):
            earlier = before.get(name)
            value = _apply_changes(dict(current[name]), earlier if isinstance(earlier, dict) else {}, value)
        current[name] = value
    return current


# These single values belong to the provider that is in use.
_ACTIVE_PROVIDER_FIELDS = ("provider", "api_key", "model", "base_url")


def _merged_save(current: dict[str, Any], before: Mapping[str, Any], after: dict[str, Any]) -> dict[str, Any]:
    """The saved credentials with our changes. The values of the active provider never mix two providers."""
    chosen = after if after.get("provider") != before.get("provider") else current
    whole = chosen is after or current.get("provider") != before.get("provider")
    active = {name: chosen[name] for name in _ACTIVE_PROVIDER_FIELDS if name in chosen}
    merged = _apply_changes(dict(current), before, after)
    if whole:
        merged = {name: value for name, value in merged.items() if name not in _ACTIVE_PROVIDER_FIELDS} | active
    return merged


def save_encrypted_credentials(
    creds: dict[str, Any], *, before: Mapping[str, Any] | None = None, db_path: str | Path | None = None,
) -> Path:
    """Save ``creds``. With ``before``, as they were read, only the changes are saved.

    Something else can have saved another key since that read, and it must stay. If both chose another provider,
    the later choice counts.
    """
    target = Path(db_path).expanduser() if db_path is not None else _credentials_db_path()
    target.parent.mkdir(parents=True, exist_ok=True)
    cipher = _cipher_for(target)
    with sqlite_connection(str(target), timeout=10) as conn:
        conn.executescript(_DDL)
        conn.execute("BEGIN IMMEDIATE")
        _set_aside_unreadable_row(conn, cipher)
        if before is not None:
            row = conn.execute("SELECT payload FROM encrypted_credentials WHERE credential_id = ?", (_ROW_ID,)).fetchone()
            creds = _merged_save(_decode_payload(cipher, row), before, creds) if row is not None else creds
        _store_payload(conn, cipher, creds)
    from nullion.runtime_config import forget_loaded_credentials

    forget_loaded_credentials()
    return target


@dataclass(frozen=True, repr=False, slots=True)
class EncryptedCredentialRow:
    """An immutable SQLite snapshot. Compare before opening the key store."""

    path: Path
    payload: str

    def decrypt(self) -> dict[str, Any] | None:
        try:
            return _decode_payload(_cipher_for(self.path), (self.payload,))
        except (InvalidToken, json.JSONDecodeError, UnicodeDecodeError, ValueError):
            return None


def encrypted_credential_row(db_path: Path) -> EncryptedCredentialRow | None:
    """The saved row, or None when nothing was saved. A read that fails, as on a busy database, is an error."""
    try:
        payload = _encrypted_sample(db_path)
    except sqlite3.Error as exc:
        raise CredentialsUnreadable(f"The saved keys and sign-ins could not be read: {exc}") from exc
    return EncryptedCredentialRow(db_path, payload) if payload is not None else None


def load_encrypted_credentials(*, db_path: str | Path | None = None) -> dict[str, Any] | None:
    target = Path(db_path).expanduser() if db_path is not None else _credentials_db_path()
    row = encrypted_credential_row(target)
    return row.decrypt() if row is not None else None


def read_other_install_credentials(home: Path) -> dict[str, Any] | None:
    """The saved credentials of another Nullion on this computer. None of its saved data, keys or settings change."""
    try:
        row = encrypted_credential_row(home / "runtime.db")
        if row is None:
            return None
        key = read_fernet_key(home / "credentials.key", storage=saved_key_storage(home),
                              keychain_service=KEYCHAIN_SERVICE, keychain_account=KEYCHAIN_ACCOUNT)
        return _decode_payload(Fernet(key), (row.payload,)) if key else None
    except (InvalidToken, KeyStorageError, OSError, ValueError):
        return None


def credentials_from_env(env: Mapping[str, str] | None = None) -> dict[str, Any]:
    """Build a credential payload from installer/runtime env vars."""
    source = os.environ if env is None else env
    provider = str(source.get("NULLION_MODEL_PROVIDER") or "").strip().lower()
    model = _first_csv_value(
        _first_env_value(source, "NULLION_MODEL", "NULLION_OPENAI_MODEL", "OPENAI_MODEL")
    )
    base_url = _first_env_value(source, "NULLION_OPENAI_BASE_URL", "OPENAI_BASE_URL")
    keys: dict[str, str] = {}
    for provider_name, names in _PROVIDER_KEY_ENV_NAMES.items():
        value = _first_env_value(source, *names)
        if value:
            keys[provider_name] = value
    if not provider:
        if keys.get("anthropic"):
            provider = "anthropic"
        elif keys.get("openai") or base_url or model:
            provider = "openai"
    payload: dict[str, Any] = {}
    if provider:
        payload["provider"] = provider
    if model:
        payload["model"] = model
    if base_url:
        payload["base_url"] = base_url
    if keys:
        payload["keys"] = keys
    active_key = keys.get(provider) if provider else ""
    if active_key:
        payload["api_key"] = active_key
    refresh = _first_env_value(source, "NULLION_CODEX_REFRESH_TOKEN")
    if refresh:
        payload["refresh_token"] = refresh
    if provider and model:
        payload["models"] = {provider: model}
    return payload


def migrate_env_credentials_to_db(
    *,
    db_path: str | Path | None = None,
    env: Mapping[str, str] | None = None,
    overwrite: bool = False,
) -> dict[str, Any] | None:
    """Persist configured env credentials into the encrypted DB.

    Updates use ``overwrite=False`` so existing encrypted credentials stay
    authoritative. Installers can pass ``overwrite=True`` after writing a fresh
    .env so the DB reflects the just-selected provider.
    """
    incoming = credentials_from_env(env)
    if not incoming:
        return load_encrypted_credentials(db_path=db_path)
    target = Path(db_path).expanduser() if db_path is not None else _credentials_db_path()
    return _merge_encrypted_row(target, lambda current: _merge_credentials(current, incoming, overwrite=overwrite))


def migrate_credentials_json_to_db(json_path: str | Path, *, db_path: str | Path | None = None) -> dict[str, Any] | None:
    source = Path(json_path).expanduser()
    if not source.exists():
        return load_encrypted_credentials(db_path=db_path)
    try:
        data = json.loads(source.read_text(encoding="utf-8"))
    except Exception:
        return load_encrypted_credentials(db_path=db_path)
    if not isinstance(data, dict) or not data:
        return load_encrypted_credentials(db_path=db_path)
    source_data = _normalize_credential_payload(data)
    target = Path(db_path).expanduser() if db_path is not None else _credentials_db_path()
    data = _merge_encrypted_row(target, lambda current: _normalize_credential_payload(
        _merge_credentials(source_data, current, overwrite=True)))
    loaded = load_encrypted_credentials(db_path=db_path)
    if not _source_credentials_preserved(source_data, loaded):
        return loaded
    try:
        source.unlink()
    except OSError:
        pass
    return loaded or data
