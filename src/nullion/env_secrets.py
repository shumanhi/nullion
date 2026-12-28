"""Keep keys, tokens and passwords of the settings file in an encrypted file beside it.

`.env.encrypted` uses the key that protects the saved provider credentials. While that file exists,
every save through Nullion puts secrets there, and every reader of the settings file gets them back
under their usual names. A secret that somebody writes into `.env` by hand is used first.

New installations start with it. Older ones keep their `.env` until somebody runs

    python -m nullion.env_secrets ~/.nullion/.env            # count only
    python -m nullion.env_secrets ~/.nullion/.env --move
    python -m nullion.env_secrets ~/.nullion/.env --undo     # also before going back to an older version
"""
from __future__ import annotations

import argparse
from collections.abc import Iterable, Mapping
import getpass
import json
import logging
import os
from pathlib import Path
import subprocess
from tempfile import NamedTemporaryFile
import time

logger = logging.getLogger(__name__)

# The names of Nullion's settings say what they hold, also those a person chooses for a connector.
_ENDINGS = ("API_KEY", "SECRET_KEY", "ACCESS_KEY", "PRIVATE_KEY", "TOKEN", "SECRET", "PASSWORD", "PASSPHRASE")
# What the installers ask for. When they leave one out, the person did not want it any more.
INSTALLER_SECRETS = frozenset({
    "NULLION_TELEGRAM_BOT_TOKEN", "NULLION_SLACK_BOT_TOKEN", "NULLION_SLACK_APP_TOKEN", "NULLION_SLACK_SIGNING_SECRET",
    "NULLION_DISCORD_BOT_TOKEN", "ANTHROPIC_API_KEY", "OPENAI_API_KEY", "NULLION_BRAVE_SEARCH_API_KEY",
    "NULLION_GOOGLE_SEARCH_API_KEY", "NULLION_PERPLEXITY_API_KEY", "MATON_API_KEY", "COMPOSIO_API_KEY",
    "NANGO_SECRET_KEY", "ACTIVEPIECES_API_KEY", "N8N_API_KEY", "NULLION_CUSTOM_CONNECTOR_TOKEN",
    "NULLION_CUSTOM_API_TOKEN", *(f"NULLION_MEDIA_{name}_API_KEY" for name in (
        "OPENAI", "ANTHROPIC", "OPENROUTER", "GEMINI", "GROQ", "MISTRAL", "DEEPSEEK", "XAI", "TOGETHER", "CUSTOM")),
})
# The names of secrets that this process loaded, also when the settings file changes later.
_loaded: set[str] = set()


class SecretsUnavailable(RuntimeError):
    pass


def is_secret(name: str) -> bool:
    return name.upper().endswith(_ENDINGS)


def remember(names: Iterable[str]) -> None:
    _loaded.update(filter(is_secret, names))


def encrypted_file(env_path: Path) -> Path:
    path = env_path.resolve()  # Saving follows a link too.
    return path.with_name(path.name + ".encrypted")


def _cipher(env_path: Path):
    from nullion.credential_store import _cipher_for

    path = env_path.resolve()
    return _cipher_for(path.with_name("runtime.db"), path)


def _only_for_owner(path: Path) -> None:
    """Windows gives a new file the access rights of its folder. Elsewhere it is private already."""
    if os.name != "nt":
        return
    try:
        subprocess.run(["icacls", str(path), "/inheritance:r", "/grant:r", f"{getpass.getuser()}:F"],
                       check=True, capture_output=True)
    except (OSError, subprocess.CalledProcessError):
        logger.warning("Could not restrict access to %s.", path)


def in_use(env_path: str | Path) -> bool:
    return encrypted_file(Path(env_path)).exists()


def load_secrets(env_path: str | Path) -> dict[str, str]:
    path = Path(env_path)
    try:
        raw = encrypted_file(path).read_bytes()
    except FileNotFoundError:
        return {}
    except OSError as exc:
        raise SecretsUnavailable(f"{encrypted_file(path)} could not be read.") from exc
    try:
        secrets = {str(name): str(value) for name, value in json.loads(_cipher(path).decrypt(raw)).items()}
    except Exception as exc:
        raise SecretsUnavailable(f"{encrypted_file(path)} could not be opened with the saved key.") from exc
    remember(secrets)
    return secrets


def _save(env_path: Path, secrets: dict[str, str]) -> None:
    target = encrypted_file(env_path)
    with NamedTemporaryFile(dir=target.parent, delete=False) as temporary:  # Readable for the owner only.
        temporary_path = Path(temporary.name)
        try:
            temporary.write(_cipher(env_path).encrypt(json.dumps(secrets, sort_keys=True).encode()))
            temporary.flush()
            os.fsync(temporary.fileno())
            temporary.close()
            _only_for_owner(temporary_path)
            os.replace(temporary_path, target)
        finally:
            temporary_path.unlink(missing_ok=True)
    if load_secrets(env_path) != secrets:
        raise SecretsUnavailable(f"{target} could not be read back.")


def set_aside_unreadable(env_path: str | Path) -> None:
    """After a lost key was replaced. The old file is kept, and new secrets can be saved again."""
    from nullion.admin_settings import _env_lock

    path = Path(env_path).expanduser().resolve()
    with _env_lock(path):
        if not in_use(path):
            return
        try:
            load_secrets(path)
        except SecretsUnavailable:
            aside = encrypted_file(path).with_name(f"{encrypted_file(path).name}.unreadable-{time.time_ns()}")
            os.replace(encrypted_file(path), aside)
            _save(path, {})


def add_secrets(env_path: str | Path, values: dict[str, str]) -> dict[str, str]:
    """The settings together with the encrypted ones. Nullion still starts when those cannot be opened."""
    if not in_use(env_path):
        return values
    try:
        secrets = load_secrets(env_path)
    except SecretsUnavailable as exc:
        logger.error("%s Keys and tokens are missing until this is repaired.", exc)
        return values
    return {**values, **{name: value for name, value in secrets.items() if not values.get(name)}}


def without_secrets(environ: Mapping[str, str]) -> dict[str, str]:
    """The environment for a shell command, without the keys and tokens of Nullion's own settings.

    A connected account is used through its connection, which asks before it changes anything. This prevents an
    accident. It does not stop a command that looks for a key on the computer itself. A key that only the person
    exports stays, except under a name that Nullion's settings use too, such as OPENAI_API_KEY."""
    from nullion.config import _read_env_lines
    from nullion.connections import connection_secret_names
    from nullion.runtime_home import nullion_runtime_home

    try:
        # A line that was added while Nullion runs.
        remember(_read_env_lines(environ.get("NULLION_ENV_FILE") or nullion_runtime_home() / ".env"))
    except (OSError, RuntimeError, ValueError):
        pass
    own = INSTALLER_SECRETS | _loaded | connection_secret_names()
    return {name: value for name, value in environ.items()
            if name not in own and not (name.startswith("NULLION_") and is_secret(name))}


def store_updates(env_path: Path, updates: dict[str, str]) -> dict[str, str | None]:
    """Save the secrets among these updates. Return what the settings file gets; None removes a line."""
    if not in_use(env_path) or not any(map(is_secret, updates)):
        return updates
    secrets = load_secrets(env_path)
    remaining: dict[str, str | None] = {}
    for name, value in updates.items():
        if not is_secret(name):
            remaining[name] = value
        elif value:
            secrets[name] = value
            remaining[name] = None
        else:
            # An empty line tells the other running processes that this secret is gone.
            secrets.pop(name, None)
            remaining[name] = ""
    _save(env_path, secrets)
    return remaining


def move_secrets(
    env_path: str | Path, *, undo: bool = False, apply: bool = False, keep: bool = False, installed: bool = False,
) -> int:
    """Move the secrets of `.env` into the encrypted file, or back. Return how many there are.

    An installation reads and rewrites `.env`. It takes the secrets back with ``keep``, so the encrypted file stays
    whole when it is interrupted, and moves them with ``installed`` once its own `.env` is complete.
    """
    from nullion.admin_settings import _env_lock, _write_env_locked
    from nullion.config import _read_env_lines

    path = Path(env_path).expanduser().resolve()
    with _env_lock(path):
        written = {name: value for name, value in _read_env_lines(path).items() if is_secret(name) and value}
        saved = load_secrets(path)
        if undo:
            missing = {name: value for name, value in saved.items() if not written.get(name)}
            if apply and in_use(path):
                _write_env_locked(path, missing)
                _only_for_owner(path)
                now = _read_env_lines(path)
                if any(now.get(name) != value for name, value in missing.items()):
                    raise SecretsUnavailable(f"{path} could not be read back. {encrypted_file(path)} was kept.")
                if not keep:
                    _sync_folder(path.parent)
                    encrypted_file(path).unlink()
            return len(missing)
        if apply:
            if installed:
                saved = {name: value for name, value in saved.items() if name not in INSTALLER_SECRETS}
            _save(path, {**saved, **written})
            _write_env_locked(path, dict.fromkeys(written))
        return len(written)


def _sync_folder(folder: Path) -> None:
    """The new settings file must be on disk before the only other copy goes."""
    if os.name == "nt":
        return
    descriptor = os.open(folder, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def readable_copies(env_path: str | Path) -> list[Path]:
    """Older copies of the settings file that still hold secrets. Nothing changes them."""
    from dotenv.parser import parse_stream

    path = Path(env_path).expanduser().resolve()
    found = []
    for copy in sorted({*path.parent.glob(path.name + "?*"), *path.parent.glob(f"config-backups/*/{path.name}")}):
        try:
            # Without the check of access rights: a copy that others can read matters most.
            with copy.open(encoding="utf-8") as stream:
                if any(line.key and line.value and is_secret(line.key) for line in parse_stream(stream)):
                    found.append(copy)
        except (OSError, ValueError):
            continue
    return found


def main() -> None:
    from nullion.config import _read_env_lines

    parser = argparse.ArgumentParser(description="Move keys, tokens and passwords out of the settings file, or back. "
                                                 "Restart Nullion afterwards. Without an option, only count them.")
    parser.add_argument("env_file", type=Path)
    choice = parser.add_mutually_exclusive_group()
    choice.add_argument("--move", action="store_true", help="Move them into the encrypted file")
    choice.add_argument("--undo", action="store_true", help="Write them back into the settings file")
    choice.add_argument("--names", action="store_true", help="Only list the names in the encrypted file")
    parser.add_argument("--keep", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--installed", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    try:
        if args.names:
            print(*sorted(name for name, value in load_secrets(args.env_file).items() if value), sep="\n")
            return
        count = move_secrets(args.env_file, undo=args.undo, apply=args.move or args.undo,
                             keep=args.keep, installed=args.installed)
        if not (args.move or args.undo):
            names = [name for name, value in _read_env_lines(args.env_file).items() if is_secret(name) and value]
            print(f"{count} secrets in the settings file" + (f": {', '.join(names)}" if names else "."))
            return
    except (OSError, RuntimeError) as exc:
        parser.exit(1, f"{exc}\n")
    print(f"{count} secrets moved to {encrypted_file(args.env_file)}." if args.move else f"{count} secrets written back.")
    if args.move:
        print("Older versions of Nullion read only the settings file. Run this with --undo before going back to one.")
        if copies := readable_copies(args.env_file):
            print("These older copies still hold readable secrets. Delete them if you no longer need them:")
            print(*(f"  {copy}" for copy in copies), sep="\n")


if __name__ == "__main__":
    main()
