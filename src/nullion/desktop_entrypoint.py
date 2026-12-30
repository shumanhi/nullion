"""Open the native Nullion window, and bring it back after restarts."""
from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys


def open_window(*, port: int, env_file: Path, path: str = "", host: str | None = None,
                reload: bool = False) -> None:
    """Open the window, or bring the open one to the front. Every part of Nullion opens it here.

    On a Mac it opens through the Nullion app, so the Dock shows one icon however the window was opened.
    A window that is already open comes to the front and keeps showing its page, so ``path`` only counts for a new one.
    ``reload`` says that the old window was just closed. macOS may still count it as open and would only look for it.
    """
    from nullion.app_launcher import mac_app

    arguments = ["--port", str(port), "--browser-fallback", "--env-file", str(env_file)]
    if host:
        arguments += ["--host", host]
    if path:
        arguments += ["--path", path]
    if app := mac_app(env_file.parent):
        opened = subprocess.run(["open", *(["-n"] if reload else []), str(app), "--args", *arguments], check=False,
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if opened.returncode == 0:
            return
    subprocess.Popen([sys.executable, "-m", "nullion.webview_app", *arguments],
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def schedule_desktop_reload(*, port: int = 8742, delay_seconds: float = 2.0) -> None:
    """Reopen a fresh native Web UI window shortly.

    Restart callers usually exit their current process soon after returning a
    response, so the desktop work runs in a detached child after a short delay.
    """
    subprocess.Popen(
        [
            sys.executable,
            "-c",
            (
                "import sys,time;"
                "time.sleep(float(sys.argv[1]));"
                "from nullion.cli import _open_desktop_entrypoint;"
                "_open_desktop_entrypoint(port=int(sys.argv[2]), force_reload=True)"
            ),
            str(max(delay_seconds, 0.0)),
            str(port),
        ],
        cwd=os.getcwd(),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
