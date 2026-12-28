"""Local encryption-key storage for Nullion data.

The encrypted databases use Fernet keys. Users can choose OS-backed key storage
through ``NULLION_KEY_STORAGE=system``. On macOS, ``keychain`` remains supported
as an explicit Keychain alias; otherwise Nullion keeps the same 0600 local key
file used by earlier releases.
"""
from __future__ import annotations

import argparse
import logging
import os
import shutil
import stat
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from tempfile import NamedTemporaryFile

from cryptography.fernet import Fernet, InvalidToken

log = logging.getLogger(__name__)

DEFAULT_KEY_STORAGE = "local"
KEY_STORAGE_ENV = "NULLION_KEY_STORAGE"
KEYCHAIN_SERVICE = "Nullion Local Data Key"
KEYCHAIN_ACCOUNT = "chat_history"
_KEYCHAIN_NOT_FOUND, _KEYCHAIN_DUPLICATE = 44, 45
# The key files that --replace-lost-key knows, with their names in the system's key storage.
LOST_KEY_NAMES = {
    "chat_history": (KEYCHAIN_SERVICE, KEYCHAIN_ACCOUNT),
    "memory": ("Nullion Runtime Memory Key", "runtime_memory"),
    "credentials": ("Nullion Credentials Key", "credentials"),
}


class KeyStorageError(RuntimeError):
    """Raised when a configured key storage backend cannot provide a key."""


class KeyStorageLocked(KeyStorageError):
    """The system's key storage did not answer or refused. The key can still be there, so trying again helps."""


# A prompt can wait for the person, but no request may hang on it.
_SECURITY_TIMEOUT_SECONDS = 30
_LOCKED_PAUSE_SECONDS = 20
# A key never changes while it exists, so a storage that is locked again later does not matter.
_read_keys: dict[tuple[str, str], str] = {}
_locked: dict[tuple[str, str], tuple[float, str]] = {}


def _read_once(service: str, account: str, read: Callable[[], str | None]) -> str | None:
    """Keep a key that was read. After a failure, wait a moment instead of asking again for every saved row."""
    name = service, account
    if name in _read_keys:
        return _read_keys[name]
    until, reason = _locked.get(name, (0.0, ""))
    if time.monotonic() < until:
        raise KeyStorageLocked(reason)
    try:
        value = read()
    except KeyStorageLocked as exc:
        _locked[name] = time.monotonic() + _LOCKED_PAUSE_SECONDS, str(exc)
        raise
    _locked.pop(name, None)
    if value:
        _read_keys[name] = value
    return value


def database_key_storage(db_path: Path, default_home: Path) -> str | None:
    """Read only the owning install's key selection, preserving first binding wins."""
    if raw := os.environ.get(KEY_STORAGE_ENV):
        return raw
    return saved_key_storage(default_home) if db_path.parent == default_home else None


def saved_key_storage(home: Path) -> str | None:
    """An install's own saved key selection, whatever this process uses."""
    from dotenv.parser import parse_stream

    try:
        with (home / ".env").open(encoding="utf-8") as stream:
            return next((binding.value for binding in parse_stream(stream)
                         if binding.key == KEY_STORAGE_ENV and binding.value is not None), None)
    except OSError:
        return None


def configured_key_storage() -> str:
    raw = os.environ.get(KEY_STORAGE_ENV, DEFAULT_KEY_STORAGE)
    return _normalize_key_storage(raw)


def _normalize_key_storage(raw: str | None) -> str:
    value = str(raw or DEFAULT_KEY_STORAGE).strip().lower()
    if value in {"keychain", "macos-keychain", "macos_keychain"}:
        return "keychain"
    if value in {"system", "native", "os", "keyring", "credential-manager", "secret-service"}:
        return "system"
    if value in {"local", "file"}:
        return "local"
    log.warning("Unknown %s=%r; using local key storage.", KEY_STORAGE_ENV, raw)
    return "local"


def read_fernet_key(local_key_path: Path, *, storage: str | None, keychain_service: str, keychain_account: str) -> bytes | None:
    """Read another install's existing key. Nothing is created, moved or changed, not even file permissions."""
    if _normalize_key_storage(storage) == "local":
        try:
            return _validate_key(local_key_path.read_bytes())
        except FileNotFoundError:
            return None
    read = _keychain_get if sys.platform == "darwin" else _system_key_get
    key = read(service=keychain_service, account=keychain_account)
    return _validate_key(key.encode("ascii")) if key else None


def load_or_create_fernet_key(
    local_key_path: Path,
    *,
    storage: str | None = None,
    keychain_service: str = KEYCHAIN_SERVICE,
    keychain_account: str = KEYCHAIN_ACCOUNT,
    encrypted_sample: Callable[[], str | None] | None = None,
) -> bytes:
    """Return a valid Fernet key from the selected storage backend.

    A key is created only when the storage reports that there is none and nothing is encrypted yet.
    Any other failure raises KeyStorageError: a new key would make the saved data unreadable for good.
    ``encrypted_sample`` returns one saved Fernet token that needs this key, or None when there is none.
    """
    selected = _normalize_key_storage(storage) if storage is not None else configured_key_storage()

    def new_key() -> bytes:
        try:
            needed = encrypted_sample is not None and encrypted_sample() is not None
        except Exception as exc:
            raise KeyStorageError(f"The key {local_key_path.name} is missing, and Nullion could not check "
                                  f"whether saved data needs it: {exc}") from exc
        if needed:
            raise KeyStorageError(
                f"The key {local_key_path.name} is missing, but saved data is encrypted with it. Nothing was changed. "
                f"Put the key back in {local_key_path} or in the system's key storage. If it is lost for good, "
                f"python -m nullion.secure_storage --replace-lost-key makes a new one; "
                "the data saved with the old key then stays unreadable.")
        return Fernet.generate_key()

    if selected == "local" and encrypted_sample is not None and not local_key_path.exists():
        _copy_system_key_to_file(local_key_path, keychain_service, keychain_account, encrypted_sample)
    if selected == "system":
        return _load_or_create_system_key(
            local_key_path,
            service=keychain_service,
            account=keychain_account,
            new_key=new_key,
        )
    if selected == "keychain":
        return _load_or_create_keychain_key(
            local_key_path,
            service=keychain_service,
            account=keychain_account,
            new_key=new_key,
        )
    return _load_or_create_local_key(local_key_path, new_key=new_key)


def read_saved_key(
    local_key_path: Path,
    *,
    storage: str | None = None,
    keychain_service: str = KEYCHAIN_SERVICE,
    keychain_account: str = KEYCHAIN_ACCOUNT,
    encrypted_sample: Callable[[], str | None],
    without_data: bool = False,
) -> None:
    """Read a key as load_or_create_fernet_key would, so that it is in this process. Nothing is created or changed.

    Without saved data no key is needed, except ``without_data``: starting makes that one right away.
    """
    selected = _normalize_key_storage(storage) if storage is not None else configured_key_storage()
    if selected == "keychain" and sys.platform != "darwin" or selected == "local" and local_key_path.exists():
        return
    if encrypted_sample() is None and (selected == "local" or not without_data):
        return
    read = _system_key_get if selected == "system" or sys.platform != "darwin" else _keychain_get
    try:
        read(service=keychain_service, account=keychain_account)
    except KeyStorageLocked:
        if selected != "local":
            raise  # With local storage the key file is lost, and unlocking something else may not help.


def _copy_system_key_to_file(
    path: Path, service: str, account: str, encrypted_sample: Callable[[], str | None],
) -> None:
    """After a switch to local storage, the key of the saved data can still be in the system's storage."""
    try:
        if (token := encrypted_sample()) is None:
            return
        read = _keychain_get if sys.platform == "darwin" else _system_key_get
        if saved := read(service=service, account=account):
            key = _validate_key(saved.encode("ascii"))
            Fernet(key).decrypt(token.encode("ascii"))  # Another install's key has the same name there.
            _write_new_key_file(path, key)
    except Exception:
        log.warning("Found no key for %s in the system's key storage.", path.name, exc_info=True)


def initialize_key_storage(
    *,
    storage: str | None = None,
    local_key_path: Path | None = None,
) -> str:
    """Create or migrate the configured key and return the backend actually used."""
    path = local_key_path or (Path.home() / ".nullion" / "chat_history.key")
    selected = _normalize_key_storage(storage) if storage is not None else configured_key_storage()
    from nullion.chat_store import encrypted_history_sample

    load_or_create_fernet_key(path, storage=selected,
                              encrypted_sample=lambda: encrypted_history_sample(path.with_suffix(".db")))
    return selected


def replace_lost_key(name: str) -> None:
    """Only for a key that is gone for good. An existing or unreachable key is never replaced."""
    home = Path(os.environ.get("NULLION_HOME") or Path.home() / ".nullion").expanduser()
    service, account = LOST_KEY_NAMES[name]
    path = Path(os.environ.get(f"NULLION_{name.upper()}_KEY_PATH") or home / f"{name}.key").expanduser()
    selected = _normalize_key_storage(database_key_storage(home / "runtime.db", home))
    if path.exists() or (selected != "local" and (
            _keychain_get if sys.platform == "darwin" else _system_key_get)(service=service, account=account)):
        raise KeyStorageError(f"The key {path.name} is not missing. Nothing was changed.")
    if selected == "local":
        _refuse_key_in_system_storage(name, home, path, service, account)
    load_or_create_fernet_key(path, storage=selected, keychain_service=service, keychain_account=account)
    if name == "credentials":
        from nullion.credential_store import set_aside_unreadable_row

        from nullion.env_secrets import set_aside_unreadable

        set_aside_unreadable_row(home / "runtime.db")  # Otherwise every new sign-in would refuse to replace it.
        set_aside_unreadable(home / ".env")


def _refuse_key_in_system_storage(name: str, home: Path, path: Path, service: str, account: str) -> None:
    """After a switch to local storage, the key that opens the data can still be where it was before."""
    from nullion.chat_store import encrypted_history_sample
    from nullion.credential_store import saved_key
    from nullion.runtime_persistence import saved_memory_key

    if name == "chat_history":
        sample = encrypted_history_sample(home / "chat_history.db")
    else:
        sample = (saved_key if name == "credentials" else saved_memory_key)(home / "runtime.db")["encrypted_sample"]()
    if sample is None:
        return
    storage, place, read = (("keychain", "the macOS Keychain", _keychain_get) if sys.platform == "darwin"
                            else ("system", "the system's key storage", _system_key_get))
    try:
        found = read(service=service, account=account)
    except KeyStorageError:
        print(f"Could not look in {place}, so the old key may still be there.", file=sys.stderr)
        return
    try:
        Fernet((found or "").encode("ascii")).decrypt(sample.encode("ascii"))
    except (InvalidToken, ValueError):
        return  # Nothing there, or the key of another install, which has the same name.
    raise KeyStorageError(
        f"The key {path.name} is not lost: it is in {place}. Set {KEY_STORAGE_ENV}={storage}. Nothing was changed.")


def _validate_key(key: bytes) -> bytes:
    key = key.strip()
    try:
        Fernet(key)
    except (TypeError, ValueError) as exc:
        raise KeyStorageError("A saved Nullion data key is damaged. Nothing was changed.") from exc
    return key


def _write_new_key_file(path: Path, key: bytes) -> bytes:
    """Never replace a file that another process wrote first."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as temporary:  # Readable for the owner only.
        temporary.write(key + b"\n")
    try:
        try:
            os.link(temporary.name, path)
        except FileExistsError:
            return _validate_key(path.read_bytes())
        except OSError:  # A disk without hard links.
            try:
                fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            except FileExistsError:
                return _validate_key(path.read_bytes())
            with os.fdopen(fd, "wb") as stream:
                stream.write(key + b"\n")
        return key
    finally:
        os.unlink(temporary.name)


def _load_or_create_local_key(path: Path, *, new_key: Callable[[], bytes] = Fernet.generate_key) -> bytes:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        permissions = stat.S_IMODE(path.stat().st_mode)
    except FileNotFoundError:
        pass
    else:
        # chmod also advances ctime when the permissions are unchanged. Do
        # not invalidate the credential owner on each read of the same key.
        if permissions != 0o600:
            os.chmod(path, 0o600)
        try:
            return _validate_key(path.read_bytes())
        except OSError as exc:
            raise KeyStorageError(f"Could not read the key {path}: {exc}") from exc
    return _write_new_key_file(path, new_key())


def _load_or_create_keychain_key(
    path: Path, *, service: str, account: str, new_key: Callable[[], bytes] = Fernet.generate_key,
) -> bytes:
    if sys.platform != "darwin":
        log.warning("Keychain storage requested on a non-macOS platform; using local key storage.")
        return _load_or_create_local_key(path, new_key=new_key)
    if not shutil.which("security"):
        log.warning("macOS security command not found; using local key storage.")
        return _load_or_create_local_key(path, new_key=new_key)

    existing = _keychain_get(service=service, account=account)
    if existing:
        return _validate_key(existing.encode("ascii"))

    if path.exists():
        key = _load_or_create_local_key(path)
        _keychain_set(service=service, account=account, value=key.decode("ascii"))
        if _keychain_get(service=service, account=account) != key.decode("ascii"):
            return key  # Keep the file until the Keychain really has this key.
        try:
            path.unlink()
            log.info("Migrated local chat-history key into macOS Keychain.")
        except OSError:
            log.warning("Migrated key into Keychain but could not remove local key file: %s", path)
        return key

    key = new_key()
    _keychain_set(service=service, account=account, value=key.decode("ascii"))
    # Another process can have saved its key first. That one counts.
    saved = _keychain_get(service=service, account=account)
    return _validate_key(saved.encode("ascii")) if saved else key


def _load_or_create_system_key(
    path: Path, *, service: str, account: str, new_key: Callable[[], bytes] = Fernet.generate_key,
) -> bytes:
    if sys.platform == "darwin":
        return _load_or_create_keychain_key(path, service=service, account=account, new_key=new_key)

    existing = _system_key_get(service=service, account=account)
    if existing:
        return _validate_key(existing.encode("ascii"))

    if path.exists():
        key = _load_or_create_local_key(path)
        _system_key_set(service=service, account=account, value=key.decode("ascii"))
        try:
            path.unlink()
            log.info("Migrated local Nullion encryption key into system keyring.")
        except OSError:
            log.warning("Migrated key into system keyring but could not remove local key file: %s", path)
        return key

    key = new_key()
    _system_key_set(service=service, account=account, value=key.decode("ascii"))
    return key


def _system_key_get(*, service: str, account: str) -> str | None:
    keyring = _import_keyring()

    def read() -> str | None:
        try:
            return keyring.get_password(service, account)
        except Exception as exc:
            raise KeyStorageLocked(f"The system's key storage can't be read. Unlock it. ({exc})") from exc

    return _read_once(service, account, read)


def _system_key_set(*, service: str, account: str, value: str) -> None:
    keyring = _import_keyring()
    try:
        keyring.set_password(service, account, value)
    except Exception as exc:
        raise KeyStorageLocked(f"Could not store Nullion data key in system keyring: {exc}") from exc


def _import_keyring():
    try:
        import keyring
    except ImportError as exc:
        raise KeyStorageError(
            "NULLION_KEY_STORAGE=system requires the 'keyring' package. "
            "Install Nullion with current dependencies or use NULLION_KEY_STORAGE=local."
        ) from exc
    return keyring


def _security(*arguments: str) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(["security", *arguments], text=True, capture_output=True, check=False,
                              timeout=_SECURITY_TIMEOUT_SECONDS)
    except (OSError, subprocess.TimeoutExpired) as exc:
        # Not the exception's own text: it repeats the arguments, and a new key is one of them.
        raise KeyStorageLocked(f"The macOS Keychain did not answer. Unlock it. ({type(exc).__name__})") from None


def _keychain_get(*, service: str, account: str) -> str | None:
    def read() -> str | None:
        result = _security("find-generic-password", "-s", service, "-a", account, "-w")
        if result.returncode == 0 and result.stdout.strip():
            return result.stdout.strip()
        if result.returncode == _KEYCHAIN_NOT_FOUND:
            return None
        # Locked, refused or broken. That says nothing about whether the key exists.
        detail = (result.stderr or "no answer").strip()
        raise KeyStorageLocked(
            f"The macOS Keychain is locked or refused access. Unlock it. ({result.returncode}: {detail})")

    return _read_once(service, account, read)


def _keychain_set(*, service: str, account: str, value: str) -> None:
    # Without -U, so an existing key is never replaced.
    result = _security("add-generic-password", "-s", service, "-a", account, "-w", value)
    if result.returncode not in {0, _KEYCHAIN_DUPLICATE}:
        detail = (result.stderr or result.stdout or "unknown Keychain error").strip()
        raise KeyStorageLocked(f"Could not store Nullion data key in macOS Keychain: {detail}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m nullion.secure_storage")
    parser.add_argument("--init", action="store_true", help="initialize configured key storage")
    parser.add_argument("--storage", choices=("local", "keychain", "system"), default=None)
    parser.add_argument("--replace-lost-key", choices=tuple(LOST_KEY_NAMES),
                        help="make a new key when the old one is lost for good; stop Nullion first, because a running "
                             "one keeps saving with the old key; data saved with that stays unreadable")
    args = parser.parse_args(argv)
    if args.replace_lost_key:
        try:
            replace_lost_key(args.replace_lost_key)
        except KeyStorageError as exc:
            parser.exit(1, f"{exc}\n")
        print("A new key was made. Restart every part of Nullion that still runs, it uses the old key.")
        return 0
    if args.init:
        try:
            used = initialize_key_storage(storage=args.storage)
        except KeyStorageError as exc:
            parser.exit(1, f"{exc}\n")
        print(used)
        return 0
    parser.print_help()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
