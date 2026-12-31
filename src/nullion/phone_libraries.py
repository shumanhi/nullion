"""The packages of the direct phone connection. Nullion fetches them at its first start, about 2 MB.

So every installation and every update has them, whether the phone app is on or not. Without internet nothing fails, and
the next start tries again. Their versions and checksums come with Nullion (phone_libraries.json), and nothing else is ever used. A folder with its
final name is complete: everything is checked beside it first. At every start the packages are checked again and unpacked
anew, so nothing that was changed or added there ever runs. aiortc also asks for ``av``, a large package
for video. The phone app sends no video or sound, so aiortc gets an empty stand-in for it, and only aiortc.
"""
from __future__ import annotations

from collections.abc import Callable
from contextlib import contextmanager
import hashlib
import importlib
import importlib.abc
import importlib.machinery
import io
import json
import logging
from pathlib import Path
import shutil
import sys
import tempfile
import threading
from types import ModuleType
import zipfile

import httpx
from packaging.tags import sys_tags
from packaging.utils import parse_wheel_filename

from nullion.runtime_home import nullion_runtime_home

logger = logging.getLogger(__name__)
_LIST = Path(__file__).with_suffix(".json")
_SECONDS = 60
_fetching = threading.Lock()


class PhoneLibrariesProblem(Exception):
    """Why they can't be used, in words for the person."""


def _wheels() -> list[dict]:
    """One package file for each library that fits this system and Python."""
    order = {tag: place for place, tag in enumerate(sys_tags())}
    chosen = []
    for files in json.loads(_LIST.read_text(encoding="utf-8")).values():
        fitting = [(min(order[tag] for tag in tags), file["file"], file) for file in files
                   if (tags := parse_wheel_filename(file["file"])[3] & order.keys())]
        if not fitting:
            raise PhoneLibrariesProblem("The phone app doesn't work on this kind of computer yet.")
        chosen.append(min(fitting, key=lambda entry: entry[:2])[2])
    return chosen


def _folder(wheels: list[dict]) -> Path:
    """Another version, or another Python after an update, has another name and is fetched anew."""
    name = hashlib.sha256("".join(wheel["sha256"] for wheel in wheels).encode()).hexdigest()[:16]
    return nullion_runtime_home() / "phone-libraries" / name


def libraries_are_here() -> bool:
    try:
        return _folder(_wheels()).is_dir()
    except PhoneLibrariesProblem:
        return False


def _fetch(client: httpx.Client, wheel: dict) -> bytes:
    data = bytearray()
    with client.stream("GET", wheel["url"]) as reply:
        reply.raise_for_status()
        for part in reply.iter_raw():
            data += part
            if len(data) > wheel["size"]:
                break
    if len(data) != wheel["size"] or hashlib.sha256(data).hexdigest() != wheel["sha256"]:
        raise PhoneLibrariesProblem(
            "What was downloaded for the phone app isn't what Nullion expects, so it was not used. Try again later.")
    return bytes(data)


def fetch_libraries(stopped: Callable[[], bool] = lambda: False) -> None:
    """Download what is missing. After an error nothing of it is left. One at a time in this program."""
    while not _fetching.acquire(timeout=0.5):
        if stopped():
            return
    try:
        _fetch_missing(stopped)
    finally:
        _fetching.release()


def fetch_libraries_ahead() -> None:
    """At the start of Nullion, so that they are there when somebody turns the phone app on. It bothers nobody."""
    def fetch() -> None:
        try:
            fetch_libraries()
        except PhoneLibrariesProblem as problem:
            logger.info("The packages of the phone app are not here yet: %s", problem)
        except Exception:
            logger.warning("The packages of the phone app could not be fetched ahead", exc_info=True)
    threading.Thread(target=fetch, name="phone-libraries", daemon=True).start()


def _fetch_missing(stopped: Callable[[], bool]) -> None:
    wheels = _wheels()
    folder = _folder(wheels)
    if folder.is_dir():
        return
    try:
        folder.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=folder.parent, prefix=".new-") as temporary:
            new = Path(temporary) / "libraries"
            new.mkdir()
            with httpx.Client(timeout=_SECONDS, follow_redirects=False, headers={"Accept-Encoding": "identity"}) as client:
                for wheel in wheels:
                    if stopped():
                        return
                    (new / wheel["file"]).write_bytes(_fetch(client, wheel))
            new.rename(folder)
    except httpx.HTTPError as error:
        logger.info("The packages of the phone app could not be downloaded (%s)", type(error).__name__)
        raise PhoneLibrariesProblem(
            "The part for the phone connection could not be downloaded. Check the internet connection and try again.") from error
    except OSError as error:
        if folder.is_dir():              # Another start was faster.
            return
        logger.warning("The packages of the phone app could not be saved", exc_info=True)
        raise PhoneLibrariesProblem("The part for the phone connection could not be saved. Is the disk full?") from error
    for old in folder.parent.iterdir():
        if old != folder:
            shutil.rmtree(old, ignore_errors=True)


class _NoVideo(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    """Stands in for ``av``: any class that aiortc names exists, and none does anything."""

    def find_spec(self, name, path=None, target=None):
        return importlib.machinery.ModuleSpec(name, self, is_package=True) if name.split(".")[0] == "av" else None

    def create_module(self, spec):
        module = ModuleType(spec.name)

        def missing(name: str):
            if not name[:1].isupper():
                raise AttributeError(name)
            return type(name, (), {})
        module.__getattr__ = missing
        return module

    def exec_module(self, module):
        pass


@contextmanager
def _without_video():
    real = {name: sys.modules.pop(name) for name in list(sys.modules) if name.split(".")[0] == "av"}
    finder = _NoVideo()
    sys.meta_path.insert(0, finder)
    try:
        yield
    finally:
        sys.meta_path.remove(finder)
        for name in [name for name in sys.modules if name.split(".")[0] == "av"]:
            del sys.modules[name]
        sys.modules.update(real)


def load_libraries() -> None:
    """Make aiortc importable in this program. Call it before anything else runs, so that nobody else meets the stand-in."""
    folder = _folder(_wheels())
    if not folder.is_dir():
        raise PhoneLibrariesProblem("The part for the phone connection is missing. Nullion downloads it when it starts with an internet connection.")
    for old in folder.glob("unpacked*"):
        shutil.rmtree(old, ignore_errors=True)
    try:
        # A new folder each time, so what could not be deleted is never used.
        unpacked = Path(tempfile.mkdtemp(prefix="unpacked-", dir=folder))
        for wheel in _wheels():
            data = (folder / wheel["file"]).read_bytes()
            if hashlib.sha256(data).hexdigest() != wheel["sha256"]:
                raise ValueError(wheel["file"])
            with zipfile.ZipFile(io.BytesIO(data)) as archive:
                archive.extractall(unpacked)
    except (OSError, ValueError) as error:
        logger.warning("The packages of the phone app were changed or are not complete", exc_info=True)
        shutil.rmtree(folder, ignore_errors=True)            # The next start downloads them again.
        raise PhoneLibrariesProblem("The part for the phone connection was damaged. Nullion downloads it again.") from error
    if str(unpacked) not in sys.path:
        sys.path.insert(0, str(unpacked))    # First: these versions count, also if others are installed.
        importlib.invalidate_caches()
    with _without_video():
        importlib.import_module("aiortc")
