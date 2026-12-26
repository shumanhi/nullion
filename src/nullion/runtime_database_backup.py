"""SQLite recovery copies taken before updates, independent of the app runtime."""

import os
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path
from time import perf_counter


_BACKUP_DEPTH = 3
_SQLITE_SUFFIXES = {".db", ".sqlite", ".sqlite3"}


def backup_path_for(target: Path, generation: int) -> Path:
    suffix = ".bak" if generation == 0 else f".bak.{generation}"
    return target.with_name(f"{target.name}{suffix}")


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


def backup_runtime_database(path: str | Path) -> Path | None:
    """Publish a committed pre-update SQLite copy, including on a live installation."""
    target = Path(path).expanduser()
    if target.suffix.lower() not in _SQLITE_SUFFIXES or not target.is_file():
        return None

    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{target.name}.backup-",
        suffix=".tmp",
        dir=target.parent,
    )
    os.close(descriptor)
    temporary = Path(temporary_name)
    deadline = perf_counter() + 15

    def progress(_status, _remaining, _total):
        if perf_counter() > deadline:
            raise TimeoutError("Runtime database backup could not obtain a consistent snapshot in time.")

    try:
        with closing(sqlite3.connect(target.resolve().as_uri() + "?mode=ro", uri=True, timeout=10)) as source:
            with closing(sqlite3.connect(str(temporary))) as destination:
                source.backup(destination, pages=256, progress=progress, sleep=0.05)
        rotate_runtime_backups(target)
        output = backup_path_for(target, 0)
        temporary.replace(output)
        return output
    finally:
        temporary.unlink(missing_ok=True)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path)
    backup_runtime_database(parser.parse_args().checkpoint)
