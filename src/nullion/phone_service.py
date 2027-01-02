"""Runs the phone app beside Nullion's web program, on every system in the same way.

No service has to be installed for it: while it is switched on, the web program keeps it running and it ends with the web
program. The open pipe to its input tells it so, also when the web program was killed.
"""
from __future__ import annotations

import logging
import os
from pathlib import Path
import subprocess
import sys
import threading
import time

from dotenv import dotenv_values

from nullion.phone_libraries import PhoneLibrariesProblem, fetch_libraries, libraries_are_here
from nullion.phone_store import clear_leftovers

logger = logging.getLogger(__name__)
_LONGEST_WAIT = 300.0
_STEADY_SECONDS = 60.0


class PhoneService:
    def __init__(self, *, checkpoint: Path, env_file: Path):
        self.checkpoint, self.env_file = checkpoint, env_file
        self.process: subprocess.Popen | None = None
        self.loading = False             # The packages of the phone connection are on their way.
        self.problem = ""                # Why it can't start, in words for the person.
        self.wanted = threading.Event()
        self._change = threading.Condition()
        self._thread: threading.Thread | None = None
        clear_leftovers()

    @property
    def running(self) -> bool:
        return self.process is not None and self.process.poll() is None

    def start(self) -> None:
        with self._change:
            self.wanted.set()
            self.problem = ""
            self._change.notify_all()    # "Try again" doesn't wait for the next try.
            if self._thread is None or not self._thread.is_alive():
                self._thread = threading.Thread(target=self._keep, name="phone-service", daemon=True)
                self._thread.start()

    def stop(self) -> None:
        with self._change:
            self.wanted.clear()
            self.problem = ""
            self._change.notify_all()
            process, thread = self.process, self._thread
        if process is not None and process.poll() is None:
            process.stdin.close()        # It ends by itself and saves what is still open.
            try:
                process.wait(25)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(5)
        if thread is not None:
            thread.join(5)
        clear_leftovers()

    def restart(self) -> None:
        self.stop()
        self.start()

    def _keep(self) -> None:
        wait = 2.0
        while self.wanted.is_set():
            if not self._have_libraries():
                with self._change:
                    if self.wanted.is_set() and self.problem:
                        self._change.wait_for(lambda: not self.wanted.is_set() or not self.problem, timeout=_LONGEST_WAIT)
                continue
            started = time.monotonic()
            with self._change:
                if not self.wanted.is_set():
                    return
                try:
                    self.process = subprocess.Popen(
                        [sys.executable, "-m", "nullion.phone_app", "--checkpoint", str(self.checkpoint),
                         "--env-file", str(self.env_file), "--ends-with-input"],
                        stdin=subprocess.PIPE, env=self._environment(),
                        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
                except OSError:
                    logger.exception("The phone app could not be started")
            if self.process is not None:
                self.process.wait()
                self.process.stdin.close()
            wait = 2.0 if time.monotonic() - started > _STEADY_SECONDS else min(wait * 2, _LONGEST_WAIT)
            with self._change:
                if self.wanted.is_set():
                    logger.warning("The phone app ended and starts again in %d seconds", wait)
                    self._change.wait_for(lambda: not self.wanted.is_set(), timeout=wait)

    def _have_libraries(self) -> bool:
        """Also after an update of Nullion that needs other versions."""
        if libraries_are_here():
            return True
        self.loading, problem = True, ""
        try:
            fetch_libraries(lambda: not self.wanted.is_set())
        except PhoneLibrariesProblem as error:
            problem = str(error)
        except Exception:
            logger.exception("The packages of the phone app could not be prepared")
            problem = "The part for the phone connection could not be prepared. Try again."
        with self._change:
            self.loading, self.problem = False, problem if self.wanted.is_set() else ""
        return not problem and libraries_are_here()

    def _environment(self) -> dict[str, str]:
        """Without the saved settings: the phone app reads them itself, so a later change reaches it like the other apps."""
        saved = dotenv_values(self.env_file) if self.env_file.is_file() else {}
        return {name: value for name, value in os.environ.items() if name not in saved or name == "NULLION_HOME"}
