"""Shared guards for user-facing console entrypoints."""

from __future__ import annotations

from contextlib import AbstractContextManager, contextmanager, nullcontext
import logging
import os
from pathlib import Path
import sys
import threading
import time
import warnings
from collections.abc import Callable
from typing import TypeVar

from portalocker import Lock
from portalocker.exceptions import LockException


logger = logging.getLogger(__name__)
T = TypeVar("T")
_NULLION_HOME_ENV = "NULLION_HOME"
_SINGLE_INSTANCE_WAIT_ENV = "NULLION_SINGLE_INSTANCE_WAIT_SECONDS"
_SINGLE_INSTANCE_DISABLED_ENV = "NULLION_DISABLE_SINGLE_INSTANCE_GUARD"


def _truthy_env(value: str | None) -> bool:
    return str(value or "").strip().lower() in {"1", "true", "yes", "on"}


def _nullion_home() -> Path:
    configured = os.environ.get(_NULLION_HOME_ENV)
    if configured and configured.strip():
        return Path(configured).expanduser()
    return Path.home() / ".nullion"


def _single_instance_wait_seconds(default: float) -> float:
    raw = os.environ.get(_SINGLE_INSTANCE_WAIT_ENV)
    if raw is None:
        return max(default, 0.0)
    try:
        return max(float(raw), 0.0)
    except ValueError:
        return max(default, 0.0)


def _lock_key(value: str) -> str:
    normalized = "".join(ch if ch.isalnum() or ch in {"-", "_", "."} else "-" for ch in value.strip().lower())
    normalized = normalized.strip(".-")
    return normalized or "default"


class SingleInstanceLock:
    """Advisory process lock backed by a small file in ``~/.nullion/locks``."""

    def __init__(self, name: str, *, lock_dir: str | Path | None = None, wait_seconds: float = 0.0) -> None:
        self.name = _lock_key(name)
        self.lock_dir = Path(lock_dir).expanduser() if lock_dir is not None else _nullion_home() / "locks"
        self.wait_seconds = max(wait_seconds, 0.0)
        self.path = self.lock_dir / f"{self.name}.lock"
        self._lock: Lock | None = None

    def acquire(self) -> bool:
        if self._lock is not None:
            return False
        self.lock_dir.mkdir(parents=True, exist_ok=True)
        lock = Lock(self.path, mode="a+", encoding="utf-8",
                    timeout=self.wait_seconds, check_interval=0.1)
        try:
            handle = lock.acquire()
        except LockException:
            return False
        try:
            self._write_metadata(handle)
        except BaseException:
            lock.release()
            raise
        self._lock = lock
        return True

    def release(self) -> None:
        lock, self._lock = self._lock, None
        if lock is not None:
            lock.release()

    def _write_metadata(self, handle) -> None:
        handle.seek(0)
        handle.truncate()
        handle.write(f"pid={os.getpid()}\n")
        handle.write(f"name={self.name}\n")
        handle.flush()


@contextmanager
def single_instance(name: str, *, lock_dir: str | Path | None = None, wait_seconds: float = 0.0):
    """Yield ``True`` only when this process owns the named instance lock."""
    if _truthy_env(os.environ.get(_SINGLE_INSTANCE_DISABLED_ENV)):
        yield True
        return
    lock = SingleInstanceLock(
        name,
        lock_dir=lock_dir,
        wait_seconds=_single_instance_wait_seconds(wait_seconds),
    )
    acquired = lock.acquire()
    try:
        yield acquired
    finally:
        if acquired:
            lock.release()


def run_single_instance_entrypoint(
    name: str,
    func: Callable[[], T],
    *,
    lock_dir: str | Path | None = None,
    wait_seconds: float = 0.0,
    description: str | None = None,
) -> T | None:
    """Run a long-lived entrypoint only when no same-named instance is active."""
    with single_instance(name, lock_dir=lock_dir, wait_seconds=wait_seconds) as acquired:
        if not acquired:
            label = description or name
            print(f"{label} is already running; not starting another instance.", file=sys.stderr)
            return None
        return func()


def start_when_keys_open(
    start: Callable[[], T],
    *,
    while_waiting: Callable[[str], AbstractContextManager[object]] = lambda reason: nullcontext(),
    pause_seconds: float = 30.0,
    checkpoint_path: str | Path | None = None,
    env_path: str | Path | None = None,
) -> T:
    """Keep the process and try again while the key of the saved data can't be read, for example in a locked Keychain.

    Leaving would only make the service manager start the next process, which fails the same way.
    A service that has not loaded its settings yet names its database and settings file.
    """
    from nullion.secure_storage import KeyStorageError

    said = None
    while True:
        try:
            _wait_for_locked_credentials(checkpoint_path, env_path)
            return start()
        except KeyStorageError as exc:
            reason = str(exc)
        if reason != said:
            said = reason
            logger.error("Nullion is waiting and tries again every %d seconds. %s", pause_seconds, reason)
        with while_waiting(reason):
            time.sleep(pause_seconds)


def wait_for_saved_keys(
    while_waiting: Callable[[Callable[[], str]], AbstractContextManager[object]],
    *,
    grace_seconds: float = 3.0,
    pause_seconds: float = 30.0,
) -> None:
    """Have the keys in this process before the start needs them.

    A locked Keychain can hold every read until somebody unlocks it. So a thread reads them, and
    ``while_waiting`` covers the whole time without a break once that takes longer than a moment.
    """
    from nullion.secure_storage import KeyStorageLocked

    storage = "Keychain. Unlock it if your Mac asks." if sys.platform == "darwin" else "system's key storage. Unlock it."
    reason = f"Nullion is waiting for the {storage}"
    settled, done = threading.Event(), False

    def read() -> None:
        nonlocal reason, done
        for read_key in _saved_key_reads():
            while True:
                try:
                    read_key()
                except KeyStorageLocked as exc:
                    if str(exc) != reason:
                        reason = str(exc)
                        logger.error("Nullion is waiting and tries again every %d seconds. %s", pause_seconds, reason)
                    settled.set()
                    time.sleep(pause_seconds)
                    continue
                except Exception:  # For example a lost key. The start itself reports it.
                    logger.debug("A saved key could not be read before the start.", exc_info=True)
                break
        done = True
        settled.set()

    reader = threading.Thread(target=read, name="nullion-saved-keys", daemon=True)
    reader.start()
    settled.wait(grace_seconds)
    if not done:
        with while_waiting(lambda: reason):
            reader.join()


def _saved_key_reads() -> list[Callable[[], None]]:
    from nullion import chat_store
    from nullion.auth import _credentials_path
    from nullion.credential_store import saved_key
    from nullion.runtime_persistence import saved_memory_key
    from nullion.secure_storage import read_saved_key
    from nullion.settings import Settings

    return [
        lambda: read_saved_key(**saved_key(_credentials_path().with_name("runtime.db"))),
        lambda: read_saved_key(**saved_memory_key(Path(Settings().checkpoint_path))),
        lambda: read_saved_key(
            chat_store._default_key_path(), without_data=True,
            encrypted_sample=lambda: chat_store.encrypted_history_sample(chat_store._default_db_path())),
    ]


def _wait_for_locked_credentials(checkpoint_path: str | Path | None, env_path: str | Path | None) -> None:
    """Without them Nullion would start, but without its model. A lost key is different: waiting does not help."""
    from nullion.auth import _credentials_path
    from nullion.credential_store import saved_key
    from nullion.secure_storage import KeyStorageError, KeyStorageLocked, read_saved_key

    if checkpoint_path is None or os.environ.get("NULLION_HOME"):
        database = _credentials_path().with_name("runtime.db")
    else:
        database = Path(checkpoint_path).expanduser().with_name("runtime.db")
    try:
        read_saved_key(**saved_key(database, Path(env_path).expanduser() if env_path else None))
    except KeyStorageLocked:
        raise
    except KeyStorageError:
        pass  # The settings loader reports it.


def _show_warnings() -> None:
    """Write warnings and errors to stderr, which is the log file of a service, there with their time.

    Python does this by itself only while nothing else listens. The live log of the web app listens too.
    """
    handler = logging.lastResort
    if handler is None or sys.stderr is None:  # A Windows program without a console has none.
        return
    if not sys.stderr.isatty():
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    logging.getLogger().addHandler(handler)


def run_user_facing_entrypoint(func: Callable[[], T]) -> T:
    """Turn an intentional terminal cancel into a clean process exit."""
    # Keep user-facing shells clean from known third-party warning noise.
    # This warning does not affect Nullion runtime behavior.
    warnings.filterwarnings(
        "ignore",
        message=r".*default value of [`'\"]?allowed_objects[`'\"]? will change.*",
        category=Warning,
    )
    _show_warnings()
    try:
        return func()
    except KeyboardInterrupt:
        print("\n  Cancelled.", file=sys.stderr)
        raise SystemExit(130) from None
