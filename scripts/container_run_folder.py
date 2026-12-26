"""Give every test run in a shared container one folder, and leave nothing behind.

A run keeps its home, temporary files and source below one folder and holds the
lock beside it while it works. Closing a run stops only the processes that belong
to that folder and then deletes it. A run that was killed is closed by the next.
"""
from __future__ import annotations

import fcntl
import os
from pathlib import Path
import re
import shutil
import signal
import sys
import time

PREFIX = 'nr.'
# The app keeps browser scratch in /tmp under a name made from its home folder.
# Homes are never reused, so an old one belongs to a finished run.
BROWSER_SCRATCH = 'nullion-browser-*'
OLD_SECONDS = 24 * 60 * 60


def members(folder: Path) -> list[int]:
    """Processes started by this run, including ones that left its process group."""
    # The whole name, so /tmp/nr.a is not found in /tmp/nr.ab.
    marker, found = re.compile(re.escape(os.fsencode(folder)) + rb'(?![\w.-])'), []
    ours, parent = set(), os.getpid()
    while parent > 1:
        ours.add(parent)
        try:
            parent = int(Path(f'/proc/{parent}/stat').read_text().rsplit(')', 1)[1].split()[1])
        except OSError:
            break
    for entry in Path('/proc').iterdir():
        if not entry.name.isdigit() or int(entry.name) in ours:
            continue
        try:
            if entry.joinpath('stat').read_text().rsplit(')', 1)[1].split()[0] == 'Z':
                continue
            known = entry.joinpath('environ').read_bytes() + entry.joinpath('cmdline').read_bytes()
            if marker.search(known) or marker.search(os.fsencode(os.readlink(entry / 'cwd'))):
                found.append(int(entry.name))
        except OSError:
            continue
    return found


def stop(folder: Path, grace: float = 5) -> None:
    for number, wait in ((signal.SIGTERM, grace), (signal.SIGKILL, 2)):
        for pid in members(folder):
            try:
                os.kill(pid, number)
            except ProcessLookupError:
                pass
        deadline = time.monotonic() + wait
        while members(folder) and time.monotonic() < deadline:
            time.sleep(.05)


def close(folder: Path) -> None:
    stop(folder)
    shutil.rmtree(folder, ignore_errors=True)
    if folder.exists():
        raise OSError(f'Could not delete {folder}')
    folder.with_name(folder.name + '.lock').unlink(missing_ok=True)


def sweep(base: Path, *, now: float | None = None) -> None:
    """Close runs that were killed. A run that still works holds its lock.

    Leftovers of others must never stop the run that is starting, so a folder that
    cannot be removed, or that another run removes first, is only reported.
    """
    now = time.time() if now is None else now
    for path in [*base.glob(PREFIX + '*'), *base.glob(BROWSER_SCRATCH)]:
        try:
            if path.is_symlink():
                continue
            if path.match(BROWSER_SCRATCH):
                if path.stat().st_mtime < now - OLD_SECONDS and not members(path):
                    shutil.rmtree(path)
            elif path.suffix == '.lock':
                # A run that was killed before it made its folder. A new run makes it at once.
                if path.stat().st_mtime < now - OLD_SECONDS and not path.with_suffix('').exists():
                    path.unlink()
            else:
                with open(path.with_name(path.name + '.lock'), 'a') as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    close(path)
        except (BlockingIOError, FileNotFoundError):
            continue
        except OSError as error:
            print(f'Left behind: {path}: {error}', file=sys.stderr)


if __name__ == '__main__':
    action, target = sys.argv[1], Path(sys.argv[2])
    if action == 'close' and target.name.startswith(PREFIX):
        close(target)
    elif action == 'sweep':
        sweep(target)
    else:
        raise SystemExit('Use: close /tmp/nr.<run> or sweep /tmp')
