"""SQLite recovery copies taken before updates, independent of the app runtime."""

import logging
import os
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path
from time import perf_counter


logger = logging.getLogger(__name__)
_BACKUP_DEPTH = 3
_WAIT_SECONDS = 30
_SQLITE_SUFFIXES = {".db", ".sqlite", ".sqlite3"}


def backup_path_for(target: Path, generation: int) -> Path:
    suffix = ".bak" if generation == 0 else f".bak.{generation}"
    return target.with_name(f"{target.name}{suffix}")


def keep_database_private(path: Path) -> None:
    """The database holds readable chat text, so only its owner may open it."""
    if os.name != "posix":
        return
    try:
        # Never open the file here: closing it would drop SQLite's locks of this process.
        if path.stat().st_mode & 0o077:
            path.chmod(0o600)
    except OSError as exc:
        logger.warning("A runtime database could not be limited to its owner: %s", exc)


def keep_database_copies_private(target: Path) -> None:
    """Older versions left the database and its copies readable for others. Every start corrects that."""
    unfinished = target.parent.glob(f".{target.name}.backup-*")
    for file in (target, *target.parent.glob(f"{target.name}.*"), *unfinished):
        if file.is_file():
            keep_database_private(file)


def rotate_runtime_backups(target: Path) -> None:
    for generation in range(_BACKUP_DEPTH - 1, -1, -1):
        source = backup_path_for(target, generation)
        try:
            if generation == _BACKUP_DEPTH - 1:
                source.unlink()
            else:
                source.replace(backup_path_for(target, generation + 1))
        except FileNotFoundError:
            continue


def copy_runtime_database(source: Path, output: Path) -> None:
    """Copy the committed state, also while Nullion is running. The copy appears complete or not at all.

    A save by another process makes SQLite start a copy in parts from the beginning, so a large database in use never
    got one. So it is made in one piece. The installers run this file alone, without the rest of Nullion.
    """
    descriptor, temporary_name = tempfile.mkstemp(  # Readable for the owner only.
        prefix=f".{source.name}.backup-",
        suffix=".tmp",
        dir=source.parent,
    )
    os.close(descriptor)
    temporary = Path(temporary_name)
    deadline = perf_counter() + _WAIT_SECONDS

    def progress(status, _remaining, _total):
        if status in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED} and perf_counter() > deadline:
            raise TimeoutError("The database stayed busy.")

    try:
        with (closing(sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)) as original,
              closing(sqlite3.connect(str(temporary))) as destination):
            original.backup(destination, pages=-1, progress=progress, sleep=0.05)
        temporary.replace(output)
    finally:
        temporary.unlink(missing_ok=True)


def backup_runtime_database(path: str | Path) -> Path | None:
    """Publish a committed pre-update SQLite copy, including on a live installation."""
    target = Path(path).expanduser()
    if target.suffix.lower() not in _SQLITE_SUFFIXES or not target.is_file():
        return None
    ready = target.with_name(f".{target.name}.backup-ready")
    copy_runtime_database(target, ready)
    rotate_runtime_backups(target)
    output = backup_path_for(target, 0)
    ready.replace(output)
    return output


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path)
    backup_runtime_database(parser.parse_args().checkpoint)
