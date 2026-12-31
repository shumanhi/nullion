"""Safe updater with automatic rollback.

Flow:
  1. fetch()     — git fetch, compare HEAD vs the selected update target
  2. snapshot()  — save pip freeze + current git commit when an update exists
  3. apply()     — reset source to the target commit + pip install -e .
  4. health()    — database readiness, application bootstraps, and /api/health
  5. rollback()  — restore pip state + git reset if health fails

Entry points:
  CLI:    nullion-cli update
  Web UI: POST /api/update  (streams progress via SSE)
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import shlex
import shutil
import sqlite3
import subprocess
import sys
import sysconfig
import tempfile
import time
import tomllib
from dataclasses import dataclass, field
from datetime import datetime
from functools import lru_cache
from pathlib import Path
from typing import Any, AsyncIterator, Callable, TypedDict

from langgraph.graph import END, START, StateGraph

from nullion.runtime_database_backup import backup_runtime_database

log = logging.getLogger(__name__)

# ── Paths ─────────────────────────────────────────────────────────────────────

def _install_dir() -> Path:
    return Path(os.environ.get("NULLION_INSTALL_DIR") or os.environ.get("NULLION_HOME") or Path.home() / ".nullion")

def _pip_command() -> list[str]:
    """Run pip through Python so Windows does not lock pip.exe during updates."""
    return [sys.executable, "-m", "pip"]


def _is_windows() -> bool:
    return os.name == "nt"

def _src_dir() -> Path:
    """Location of the cloned/checked-out source (git repo root).

    Resolution order:
    1. NULLION_SRC_DIR env var (explicit override)
    2. Walk up from this file's location to find .git root (works for editable installs)
    3. ~/.nullion/src (classic installer layout)
    """
    explicit = os.environ.get("NULLION_SRC_DIR")
    if explicit:
        return Path(explicit)

    # Walk up from this module's file to find the .git root
    candidate = Path(__file__).resolve().parent
    for _ in range(8):
        if (candidate / ".git").exists():
            return candidate
        parent = candidate.parent
        if parent == candidate:
            break
        candidate = parent

    # Fallback: installer layout
    return _install_dir() / "src"


def _subprocess_cwd(preferred: Path | None = None) -> Path:
    """Return an existing directory for subprocesses that do not need caller cwd."""
    home = Path.home()
    candidates = [preferred, _src_dir(), _install_dir(), home]
    for candidate in candidates:
        if candidate is not None and candidate.exists():
            return candidate
    return home


def _verify_pdf_runtime_dependencies() -> None:
    result = subprocess.run(
        [sys.executable, "-c", "import PIL; import pypdf; import pypdfium2; import pdfplumber"],
        capture_output=True,
        text=True,
        cwd=_subprocess_cwd(),
    )
    if result.returncode != 0:
        details = result.stderr.strip() or result.stdout.strip() or "missing PIL, pypdf, pypdfium2 or pdfplumber"
        raise RuntimeError(f"PDF runtime dependency check failed: {details}")


def _install_playwright_chromium() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "playwright", "install", "chromium"],
        capture_output=True,
        text=True,
        cwd=_subprocess_cwd(),
        env={**os.environ, "PLAYWRIGHT_SKIP_BROWSER_GC": "1"},
        timeout=300,
    )
    if result.returncode != 0:
        details = result.stderr.strip() or result.stdout.strip() or "Chromium installation failed"
        raise RuntimeError(f"Playwright runtime installation failed: {details}")


# The updater in v0.12.0 and earlier stops the migration step after 45 seconds
# and rolls back. Database copy, migrations and this wait must fit in that time.
_BROWSER_DOWNLOAD_WAIT = 20.0
# Set by callers that already saved the database copy and installed Chromium.
_UPDATE_PREPARED_ENV = "NULLION_UPDATE_PREPARED"
_UPDATE_RESTARTS_ENV = "NULLION_UPDATE_RESTARTS"


def _start_browser_download() -> subprocess.Popen | None:
    """Start the Chromium download so that it can outlive the migration step."""
    options: dict[str, Any] = (
        {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.CREATE_NO_WINDOW}
        if _is_windows()
        else {"start_new_session": True}
    )
    try:
        # An older updater waits until every copy of its output pipe is closed,
        # so the download must not inherit them.
        return subprocess.Popen(
            [sys.executable, "-m", "playwright", "install", "chromium"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            cwd=_subprocess_cwd(),
            env={**os.environ, "PLAYWRIGHT_SKIP_BROWSER_GC": "1"},
            **options,
        )
    except OSError as exc:
        log.warning("Chromium download could not start: %s", exc)
        return None


def _browser_download_warning(download: subprocess.Popen | None, deadline: float) -> str | None:
    """Wait until the deadline, then say what the user has to run, if anything."""
    arguments = [sys.executable, "-m", "playwright", "install", "chromium"]
    command = subprocess.list2cmdline(arguments) if _is_windows() else shlex.join(arguments)
    if download is not None:
        try:
            if download.wait(timeout=max(0.0, deadline - time.monotonic())) == 0:
                return None
        except subprocess.TimeoutExpired:
            return (
                "Chromium, which Nullion needs to read web pages, is still downloading in the background. "
                f"If web pages don't open in a few minutes, run: {command}"
            )
    return f"Chromium, which Nullion needs to read web pages, could not be installed. To install it, run: {command}"


def _copy_database_in_use(checkpoint: str | Path) -> None:
    """Nullion's own saves wait for the copy instead of failing."""
    from portalocker.exceptions import BaseLockException

    from nullion.runtime_persistence import _runtime_store_file_lock

    try:
        with _runtime_store_file_lock(Path(checkpoint), timeout_seconds=30):
            backup_runtime_database(checkpoint)
    except BaseLockException as exc:
        raise OSError(f"The database could not be locked: {exc}") from exc


def _backup_dir() -> Path:
    d = _install_dir() / "backups"
    d.mkdir(parents=True, exist_ok=True)
    return d


# ── Data types ────────────────────────────────────────────────────────────────

@dataclass
class UpdateProgress:
    step:    str
    message: str
    ok:      bool = True
    version: str  = ""  # the version that this update installs, once it is known

@dataclass
class UpdateResult:
    success:        bool
    rolled_back:    bool = False
    from_version:   str  = ""
    to_version:     str  = ""
    from_commit:    str  = ""
    to_commit:      str  = ""
    error:          str  = ""
    snapshot_path:   str  = ""
    steps:          list[UpdateProgress] = field(default_factory=list)
    # The code on disk is no longer the code that runs. A process of its own restarts Nullion (see update_restart.py).
    restart_needed: bool = False
    # Running work took too long, so nothing was changed.
    busy: bool = False
    # Another update has not ended yet.
    already_running: bool = False

    @property
    def nothing_changed(self) -> bool:
        return not self.success and not any(step.step == "apply" for step in self.steps)


@dataclass(frozen=True)
class UpdateTarget:
    channel: str
    ref:     str
    commit:  str
    label:   str


# ── Git helpers ───────────────────────────────────────────────────────────────

def _git(*args: str, cwd: Path | None = None) -> tuple[int, str]:
    cwd = cwd or _src_dir()
    result = subprocess.run(
        ["git", *args],
        cwd=cwd,
        capture_output=True,
        text=True,
        timeout=30,
    )
    return result.returncode, (result.stdout + result.stderr).strip()

def _current_commit(cwd: Path | None = None) -> str:
    _, out = _git("rev-parse", "--short", "HEAD", cwd=cwd)
    return out.strip()

def _current_commit_full(cwd: Path | None = None) -> str:
    _, out = _git("rev-parse", "HEAD", cwd=cwd)
    return out.strip()

def _version_label(ref: str = "HEAD", cwd: Path | None = None) -> str:
    args = ("describe", "--tags", "--always", "--dirty") if ref == "HEAD" else ("describe", "--tags", "--always", ref)
    code, out = _git(*args, cwd=cwd)
    if code == 0 and out.strip():
        return out.strip()
    code, out = _git("rev-parse", "--short", ref, cwd=cwd)
    return out.strip() if code == 0 and out.strip() else ref

def _fetch_update_refs(cwd: Path | None = None) -> None:
    code, out = _git("fetch", "--quiet", "origin", "main", cwd=cwd)
    if code != 0:
        raise RuntimeError(out or "git fetch failed")
    code, out = _git("rev-parse", "--is-shallow-repository", cwd=cwd)
    if code == 0 and out.strip() == "true":
        code, out = _git("fetch", "--quiet", "--unshallow", "origin", cwd=cwd)
        if code != 0:
            raise RuntimeError(out or "git unshallow failed")
    # Force-refresh and prune release tags so a deleted/stale local tag cannot
    # masquerade as the latest available release.
    code, out = _git("fetch", "--quiet", "--prune", "--prune-tags", "--force", "origin", "refs/tags/*:refs/tags/*", cwd=cwd)
    if code != 0:
        raise RuntimeError(out or "git tag fetch failed")


def _latest_release_tag(cwd: Path | None = None) -> str:
    code, out = _git("describe", "--tags", "--abbrev=0", "--match", "v[0-9]*", "origin/main", cwd=cwd)
    if code != 0:
        raise RuntimeError(out or "could not resolve latest release tag")
    tag = out.strip()
    if tag:
        return tag
    raise RuntimeError("No release tags found. Use `nullion update --hash` to update to the latest repository commit.")


def _nearest_reachable_release_tag(ref: str = "HEAD", cwd: Path | None = None) -> str:
    code, out = _git("describe", "--tags", "--abbrev=0", "--match", "v[0-9]*", ref, cwd=cwd)
    if code != 0 or not out.strip():
        raise RuntimeError(out or f"could not resolve release tag for {ref}")
    return out.strip()


def _update_target(channel: str = "release", cwd: Path | None = None) -> UpdateTarget:
    """Resolve the update target.

    ``release`` follows the latest version tag. ``hash`` follows origin/main,
    which is useful for testing unreleased commits.
    """
    normalized = (channel or "release").strip().lower()
    _fetch_update_refs(cwd=cwd)
    if normalized == "hash":
        ref = "origin/main"
        code, out = _git("rev-parse", "--short", ref, cwd=cwd)
        if code != 0:
            raise RuntimeError(out or "could not resolve origin/main")
        return UpdateTarget(channel="hash", ref=ref, commit=out.strip(), label=_version_label(ref, cwd=cwd))
    if normalized != "release":
        raise ValueError(f"Unknown update channel: {channel}")

    tag = _latest_release_tag(cwd=cwd)
    code, out = _git("rev-parse", "--short", f"{tag}^{{commit}}", cwd=cwd)
    if code != 0:
        raise RuntimeError(out or f"could not resolve release tag {tag}")
    return UpdateTarget(channel="release", ref=tag, commit=out.strip(), label=tag)


def _commit_relation(local_commit: str, remote_commit: str, cwd: Path | None = None) -> str:
    """Return current, behind, ahead, or diverged for local HEAD vs target commit."""
    if local_commit == remote_commit:
        return "current"

    code, out = _git("merge-base", "--is-ancestor", local_commit, remote_commit, cwd=cwd)
    if code == 0:
        return "behind"
    if code != 1:
        raise RuntimeError(out or "could not compare local commit with origin/main")

    code, out = _git("merge-base", "--is-ancestor", remote_commit, local_commit, cwd=cwd)
    if code == 0:
        return "ahead"
    if code != 1:
        raise RuntimeError(out or "could not compare origin/main with local commit")

    return "diverged"


# ── Snapshot / rollback ───────────────────────────────────────────────────────

def _snapshot_name() -> str:
    return datetime.now().strftime("%Y%m%d_%H%M%S")

def _release_rollback_ref_for_snapshot(from_ref: str = "HEAD", cwd: Path | None = None) -> str | None:
    """Return the shipped release tag that should be used for rollback.

    A release-channel update can be started from an installer checkout that is
    accidentally one or more commits past the last tag. Rollback should return
    that installation to the prior shipped release, not preserve the branch
    commit that contaminated the source checkout.
    """
    try:
        return _nearest_reachable_release_tag(from_ref, cwd=cwd)
    except Exception as exc:
        log.warning("Could not resolve release rollback tag for %s: %s", from_ref, exc)
        return None


def snapshot(*, rollback_ref: str | None = None, rollback_label: str | None = None) -> Path:
    """Freeze current pip state and record git commit. Returns snapshot dir."""
    tag  = _snapshot_name()
    snap = _backup_dir() / tag
    snap.mkdir(parents=True)

    result = subprocess.run(
        [*_pip_command(), "freeze"],
        capture_output=True, text=True,
        cwd=_subprocess_cwd(),
    )
    (snap / "requirements.txt").write_text(result.stdout)

    # git commit
    commit = _current_commit_full()
    (snap / "git_commit.txt").write_text(commit)
    if rollback_ref:
        code, out = _git("rev-parse", "--verify", f"{rollback_ref}^{{commit}}")
        if code != 0:
            raise RuntimeError(out or f"could not resolve rollback ref {rollback_ref}")
        rollback_commit = out.strip().splitlines()[-1].strip()
        (snap / "rollback_git_commit.txt").write_text(rollback_commit)
        (snap / "rollback_label.txt").write_text(rollback_label or rollback_ref)

    # keep only last 3 snapshots
    snaps = sorted(_backup_dir().glob("2*"))
    for old in snaps[:-3]:
        shutil.rmtree(old, ignore_errors=True)

    log.info("Snapshot saved: %s (commit %s)", snap, commit)
    return snap


# Short or full SHA-1 / SHA-256 git commit hash pattern.
_GIT_HASH_RE = re.compile(r"^[0-9a-f]{7,64}$", re.IGNORECASE)

# Lines in a pip requirements.txt that are not comments or blank must start
# with a package name token, an option flag, a URL scheme, or a path marker.
_SAFE_REQ_LINE_RE = re.compile(
    r"^(\s*#|"          # comment
    r"\s*$|"            # blank
    r"[A-Za-z0-9_\-\.]|"  # package name
    r"-[rRcCfiqe]\s|"   # common pip flags: -r, -c, -f, -i, -q, -e
    r"--[a-z]|"         # long flags like --index-url
    r"https?://|"       # URL requirement
    r"git\+|"           # VCS requirement
    r"file://|"         # file URL
    r"\./|\.\./"        # relative path
    r")"
)


def _validate_commit_hash(raw: str) -> str:
    """Return a verified full commit hash, accepting old short-hash snapshots."""
    stripped = raw.strip()
    if not _GIT_HASH_RE.match(stripped):
        raise ValueError(
            f"Refusing rollback: '{stripped[:80]}' is not a valid git commit hash"
        )
    code, out = _git("rev-parse", "--verify", f"{stripped}^{{commit}}")
    if code != 0:
        raise ValueError(
            f"Refusing rollback: '{stripped[:80]}' does not resolve to a commit"
        )
    resolved = out.strip().splitlines()[-1].strip()
    if not re.match(r"^[0-9a-f]{40,64}$", resolved, re.IGNORECASE):
        raise ValueError(
            f"Refusing rollback: '{stripped[:80]}' resolved to an invalid commit"
        )
    return resolved


def _validate_requirements_content(content: str) -> None:
    """Raise ValueError if the requirements file contains suspicious lines."""
    for i, line in enumerate(content.splitlines(), start=1):
        if not _SAFE_REQ_LINE_RE.match(line):
            raise ValueError(
                f"Refusing pip install: requirements line {i} looks unsafe: "
                f"'{line[:120]}'"
            )


_EDITABLE_SELF_RE = re.compile(
    r"^\s*-e\s+(?:(?:git\+)?(?:file://)?[^\s#]*(?:nullion|project-nullion)[^\s#]*|[^\s#]+#egg=(?:nullion|project-nullion))\s*$",
    re.IGNORECASE,
)
_DIRECT_SELF_RE = re.compile(
    r"^\s*(?:nullion|project-nullion)\s*@\s+(?:git\+)?(?:file://)?[^\s]*(?:nullion|project-nullion)[^\s]*\s*$",
    re.IGNORECASE,
)
_PINNED_SELF_RE = re.compile(
    r"^\s*(?:nullion|project-nullion)\s*(?:==|===|~=|!=|<=|>=|<|>)",
    re.IGNORECASE,
)


def _requirements_without_editable_self(content: str) -> str:
    """Return requirements with Nullion's own install entry removed."""
    kept: list[str] = []
    for line in content.splitlines():
        if (
            _EDITABLE_SELF_RE.match(line)
            or _DIRECT_SELF_RE.match(line)
            or _PINNED_SELF_RE.match(line)
        ):
            continue
        kept.append(line)
    return "\n".join(kept) + ("\n" if kept else "")


def _is_windows_locked_entrypoint_restore_error(stderr: str) -> bool:
    normalized = stderr.lower()
    return (
        _is_windows()
        and "winerror 32" in normalized
        and ".exe" in normalized
        and (".deleteme" in normalized or "being used by another process" in normalized)
        and ("nullion" in normalized or "project-nullion" in normalized)
    )


def _editable_source_imports(src: Path) -> bool:
    env = os.environ.copy()
    source_paths = [src]
    package_src = src / "src"
    if package_src.exists():
        source_paths.insert(0, package_src)
    source_path = os.pathsep.join(str(path) for path in source_paths)
    existing_pythonpath = env.get("PYTHONPATH")
    env["PYTHONPATH"] = source_path if not existing_pythonpath else f"{source_path}{os.pathsep}{existing_pythonpath}"
    result = subprocess.run(
        [sys.executable, "-c", "import nullion, nullion.cli, nullion.updater"],
        capture_output=True,
        text=True,
        cwd=_subprocess_cwd(src),
        env=env,
    )
    if result.returncode != 0:
        log.error("Restored source import check failed: %s", result.stderr or result.stdout)
        return False
    return True


def _runtime_dependency_requirements(src: Path) -> list[str]:
    pyproject_path = src / "pyproject.toml"
    data = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    project = data.get("project") if isinstance(data, dict) else {}
    dependencies = project.get("dependencies") if isinstance(project, dict) else []
    return [str(item).strip() for item in dependencies if str(item).strip()]


def _site_packages_dir() -> Path:
    paths = sysconfig.get_paths()
    for key in ("purelib", "platlib"):
        value = paths.get(key)
        if value:
            return Path(value)
    raise RuntimeError("Could not resolve Python site-packages directory.")


def _ensure_windows_editable_source_path(src: Path) -> None:
    """Make the checked-out source importable without rewriting locked .exe launchers."""
    package_src = (src / "src").resolve()
    if not (package_src / "nullion").exists():
        raise RuntimeError(f"Nullion package source is missing at {package_src}")

    site_packages = _site_packages_dir()
    site_packages.mkdir(parents=True, exist_ok=True)
    pth_path = site_packages / "nullion-editable-src.pth"
    desired = str(package_src)
    existing = pth_path.read_text(encoding="utf-8").splitlines() if pth_path.exists() else []
    if desired not in [line.strip() for line in existing]:
        pth_path.write_text(desired + "\n", encoding="utf-8")

    result = subprocess.run(
        [sys.executable, "-c", "import nullion, nullion.cli, nullion.updater"],
        capture_output=True,
        text=True,
        cwd=_subprocess_cwd(src),
    )
    if result.returncode != 0:
        details = result.stderr.strip() or result.stdout.strip() or "import failed"
        raise RuntimeError(f"Nullion import check failed after editable path repair: {details}")


def _install_runtime_dependencies_from_pyproject(src: Path) -> subprocess.CompletedProcess[str]:
    try:
        requirements = _runtime_dependency_requirements(src)
    except Exception as exc:
        return subprocess.CompletedProcess(
            args=[*_pip_command(), "install", "-r", "<pyproject dependencies>"],
            returncode=1,
            stdout="",
            stderr=f"Could not read runtime dependencies from pyproject.toml: {exc}",
        )
    if not requirements:
        return subprocess.CompletedProcess(args=[], returncode=0, stdout="", stderr="")
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", delete=False, suffix=".txt") as tmp:
        tmp.write("\n".join(requirements) + "\n")
        tmp_path = Path(tmp.name)
    try:
        return subprocess.run(
            [*_pip_command(), "install", "--quiet", "-r", str(tmp_path)],
            capture_output=True,
            text=True,
            cwd=_subprocess_cwd(src),
        )
    finally:
        tmp_path.unlink(missing_ok=True)


def _install_updated_dependencies(src: Path) -> subprocess.CompletedProcess[str]:
    if _is_windows():
        result = _install_runtime_dependencies_from_pyproject(src)
        if result.returncode == 0 or _is_windows_locked_entrypoint_restore_error(result.stderr):
            try:
                _ensure_windows_editable_source_path(src)
            except Exception as exc:
                return subprocess.CompletedProcess(
                    args=[*_pip_command(), "install", "-r", "<pyproject dependencies>"],
                    returncode=1,
                    stdout=result.stdout,
                    stderr=str(exc),
                )
            if result.returncode != 0:
                log.warning(
                    "pip dependency install hit a locked Windows Nullion launcher; source import path repaired."
                )
                return subprocess.CompletedProcess(
                    args=getattr(result, "args", [*_pip_command(), "install", "-r", "<pyproject dependencies>"]),
                    returncode=0,
                    stdout=result.stdout,
                    stderr=result.stderr,
                )
        return result
    return subprocess.run(
        [*_pip_command(), "install", "--quiet", "-e", str(src)],
        capture_output=True,
        text=True,
        cwd=_subprocess_cwd(src),
    )


def _restore_snapshot_requirements(req_file: Path) -> subprocess.CompletedProcess[str]:
    content = req_file.read_text()
    _validate_requirements_content(content)
    restored = _requirements_without_editable_self(content)
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", delete=False, suffix=".txt") as tmp:
        tmp.write(restored)
        tmp_path = Path(tmp.name)
    try:
        return subprocess.run(
            [*_pip_command(), "install", "--quiet", "-r", str(tmp_path)],
            capture_output=True,
            text=True,
            cwd=_subprocess_cwd(),
        )
    finally:
        tmp_path.unlink(missing_ok=True)


def _secrets_are_encrypted() -> bool:
    from nullion.env_secrets import in_use

    env_path = _default_env_path()
    return env_path is not None and in_use(env_path)


def _return_secrets_for(commit_hash: str, source: Path | None = None) -> bool:
    """A version without `env_secrets.py` reads keys and tokens only from the settings file."""
    if _git("cat-file", "-e", f"{commit_hash}:src/nullion/env_secrets.py", cwd=source)[0] == 0:
        return True
    try:
        from nullion.env_secrets import move_secrets

        if _secrets_are_encrypted():
            move_secrets(_default_env_path(), undo=True, apply=True)
        return True
    except Exception as exc:
        log.error("Rollback aborted: the older version could not read the keys and tokens. %s", exc)
        return False


def rollback(snap: Path) -> bool:
    """Restore pip state and git commit from snapshot. Returns True on success."""
    try:
        commit_file = snap / "rollback_git_commit.txt"
        if not commit_file.exists():
            commit_file = snap / "git_commit.txt"
        req_file    = snap / "requirements.txt"
        if commit_file.exists():
            try:
                commit_hash = _validate_commit_hash(commit_file.read_text())
            except ValueError as exc:
                log.error("Rollback aborted: %s", exc)
                return False
            if not _return_secrets_for(commit_hash):
                return False
            code, out = _git("reset", "--hard", commit_hash)
            if code != 0:
                log.error("git reset failed: %s", out)
                return False

        if req_file.exists():
            try:
                result = _restore_snapshot_requirements(req_file)
            except ValueError as exc:
                log.error("Rollback aborted: %s", exc)
                return False
            if result.returncode != 0:
                if _is_windows_locked_entrypoint_restore_error(result.stderr) and _editable_source_imports(_src_dir()):
                    log.warning(
                        "pip restore hit a locked Windows Nullion launcher; restored source imports successfully."
                    )
                    return True
                log.error("pip restore failed: %s", result.stderr)
                return False

        log.info("Rollback to %s successful.", snap.name)
        return True
    except Exception as exc:
        log.error("Rollback error: %s", exc)
        return False


# ── Health check ──────────────────────────────────────────────────────────────

def _probe_web_status(port: int = 8742, timeout: float = 10.0) -> bool:
    try:
        import urllib.request
        url = f"http://localhost:{port}/api/health"
        with urllib.request.urlopen(url, timeout=timeout) as r:
            if getattr(r, "status", 200) >= 400:
                return False
            data = json.loads(r.read())
            return data.get("status") == "ok"
    except Exception as exc:
        log.warning("Web health probe failed on port %s: %s", port, exc)
        return False


def _default_env_path() -> Path | None:
    explicit = os.environ.get("NULLION_ENV_FILE")
    if explicit:
        return Path(explicit)
    installed = _install_dir() / ".env"
    if installed.exists():
        return installed
    local = _src_dir() / ".env"
    if local.exists():
        return local
    return None


def _default_checkpoint_path() -> Path:
    explicit = os.environ.get("NULLION_CHECKPOINT_PATH") or os.environ.get("NULLION_CHECKPOINT")
    if explicit:
        return Path(explicit)
    data_dir = os.environ.get("NULLION_DATA_DIR")
    if data_dir:
        return Path(data_dir).expanduser() / "runtime.db"
    installed = _install_dir() / "runtime.db"
    if installed.exists():
        return installed
    return _src_dir() / "runtime.db"


def run_post_update_migrations(
    *,
    env_path: str | Path | None = None,
    checkpoint_path: str | Path | None = None,
    install_dir: str | Path | None = None,
    overwrite_env_credentials: bool = False,
) -> dict[str, object]:
    """Import legacy runtime/credential files into the DB after an update.

    Updaters up to v0.12.0 neither copy the database nor install Chromium. This
    step is the first new code they run, so it does both unless told otherwise.
    """
    browser_deadline = time.monotonic() + _BROWSER_DOWNLOAD_WAIT
    prepared = os.environ.get(_UPDATE_PREPARED_ENV) == "1"
    resolved_install_dir = Path(install_dir).expanduser() if install_dir is not None else _install_dir()
    checkpoint = Path(checkpoint_path).expanduser() if checkpoint_path is not None else resolved_install_dir / "runtime.db"
    resolved_env_path = Path(env_path).expanduser() if env_path is not None else _default_env_path()
    loaded_env_values: dict[str, str] = {}
    if resolved_env_path is not None:
        try:
            from nullion.config import load_env_file_into_environ

            loaded_env_values = load_env_file_into_environ(resolved_env_path)
        except Exception as exc:
            log.warning("Could not load env file before migration; continuing with existing environment.")
            log.debug("Could not load env file before migration: %s", resolved_env_path, exc_info=True)

    details: dict[str, object] = {
        "checkpoint_path": str(checkpoint),
        "credentials_json_path": str(resolved_install_dir / "credentials.json"),
        "credentials_imported": False,
        "env_credentials_imported": False,
        "credentials_json_deleted": False,
        "runtime_json_path": str(checkpoint.with_name("runtime-store.json")),
        "runtime_imported": False,
        "memory_migrated": False,
        "memory_rows_encrypted": 0,
        "memory_rows_quarantined": 0,
        "startup_maintenance": {},
        "warnings": [],
    }

    browser_download = None
    if not prepared:
        browser_download = _start_browser_download()
        try:
            _copy_database_in_use(checkpoint)
        except (OSError, sqlite3.Error) as exc:
            details["warnings"].append(f"runtime database backup could not be saved: {exc}")
            log.warning("Runtime database backup before migration failed: %s", exc)

    try:
        from nullion.credential_store import migrate_credentials_json_to_db, migrate_env_credentials_to_db

        credentials_json = resolved_install_dir / "credentials.json"
        had_credentials_json = credentials_json.exists()
        migrated_credentials = migrate_credentials_json_to_db(credentials_json, db_path=checkpoint)
        before_env = dict(migrated_credentials or {})
        credential_env = {**os.environ, **loaded_env_values}
        migrated_credentials = (
            migrate_env_credentials_to_db(
                db_path=checkpoint,
                env=credential_env,
                overwrite=overwrite_env_credentials,
            )
            or migrated_credentials
        )
        details["credentials_imported"] = bool(had_credentials_json and migrated_credentials)
        details["env_credentials_imported"] = bool(migrated_credentials and migrated_credentials != before_env)
        details["credentials_json_deleted"] = bool(had_credentials_json and not credentials_json.exists())
    except Exception as exc:
        details["warnings"].append("credential migration skipped; existing credentials were left unchanged")
        log.warning("Credential migration skipped; existing credentials were left unchanged.")
        log.debug("Credential migration skipped: %s", exc, exc_info=True)

    try:
        from nullion.runtime_persistence import migrate_sqlite_runtime_memory_payloads

        memory_migration = migrate_sqlite_runtime_memory_payloads(checkpoint)
        details["memory_migrated"] = bool(memory_migration.get("encrypted_rows") or memory_migration.get("quarantined_rows"))
        details["memory_rows_encrypted"] = int(memory_migration.get("encrypted_rows") or 0)
        details["memory_rows_quarantined"] = int(memory_migration.get("quarantined_rows") or 0)
        quarantined = int(memory_migration.get("quarantined_rows") or 0)
        if quarantined:
            details["warnings"].append(
                f"{quarantined} old memory row(s) could not be imported and were moved aside. "
                "You can continue by deleting old memories if you do not need them."
            )
    except Exception as exc:
        details["warnings"].append(
            "memory encryption migration skipped; existing memories were left unchanged"
        )
        log.warning("Memory encryption migration skipped; existing memories were left unchanged.")
        log.debug("Memory encryption migration skipped: %s", exc, exc_info=True)

    try:
        from nullion.startup_maintenance import run_startup_maintenance

        details["startup_maintenance"] = run_startup_maintenance(checkpoint)
    except Exception as exc:
        details["warnings"].append("startup maintenance skipped; existing runtime data was left unchanged")
        log.warning("Startup maintenance skipped; existing runtime data was left unchanged.")
        log.debug("Startup maintenance skipped: %s", exc, exc_info=True)

    try:
        from nullion.runtime_persistence import _is_sqlite_runtime_path

        runtime_json = checkpoint.with_name("runtime-store.json")
        had_runtime_json = runtime_json.exists()
        if had_runtime_json or not checkpoint.exists() or not _is_sqlite_runtime_path(checkpoint):
            from nullion.runtime import bootstrap_persistent_runtime

            runtime = bootstrap_persistent_runtime(checkpoint)
            runtime.checkpoint()
        details["runtime_imported"] = bool(had_runtime_json and checkpoint.exists())
    except Exception as exc:
        details["warnings"].append("runtime migration skipped; existing runtime data was left unchanged")
        log.warning("Runtime migration skipped; existing runtime data was left unchanged.")
        log.debug("Runtime migration skipped: %s", exc, exc_info=True)

    from nullion import app_launcher

    if (icon := app_launcher.install(resolved_install_dir)) is not None:
        details["app_icon"] = str(icon)

    if not prepared and (warning := _browser_download_warning(browser_download, browser_deadline)):
        details["warnings"].append(warning)
        log.warning("%s", warning)

    if os.environ.get(_UPDATE_RESTARTS_ENV) != "1":
        try:
            from nullion.update_restart import start_for_old_updater

            start_for_old_updater(checkpoint)
        except Exception as exc:
            log.warning("The restart after this update could not be prepared: %s", exc, exc_info=True)
    return details


def fresh_post_update_migrations(
    *,
    env_path: str | Path | None = None,
    checkpoint_path: str | Path | None = None,
    install_dir: str | Path | None = None,
    overwrite_env_credentials: bool = False,
) -> dict[str, object]:
    """Run post-update migrations from the freshly installed package."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import json, sys\n"
                "from nullion.updater import run_post_update_migrations\n"
                "env_path = sys.argv[1] or None\n"
                "checkpoint_path = sys.argv[2] or None\n"
                "install_dir = sys.argv[3] or None\n"
                "overwrite_env_credentials = sys.argv[4].lower() in {'1', 'true', 'yes'}\n"
                "print(json.dumps(run_post_update_migrations(\n"
                "    env_path=env_path,\n"
                "    checkpoint_path=checkpoint_path,\n"
                "    install_dir=install_dir,\n"
                "    overwrite_env_credentials=overwrite_env_credentials,\n"
                "), sort_keys=True))\n"
            ),
            "" if env_path is None else str(env_path),
            "" if checkpoint_path is None else str(checkpoint_path),
            "" if install_dir is None else str(install_dir),
            "true" if overwrite_env_credentials else "false",
        ],
        capture_output=True,
        text=True,
        timeout=45,
        cwd=_src_dir(),
        # This updater copied the database and installed Chromium in earlier steps.
        env={**os.environ, _UPDATE_PREPARED_ENV: "1", _UPDATE_RESTARTS_ENV: "1"},
    )
    if result.returncode != 0:
        detail = (result.stderr or result.stdout).strip()
        raise RuntimeError(detail or "post-update migration failed")
    try:
        payload = json.loads(result.stdout.strip().splitlines()[-1])
    except Exception as exc:
        raise RuntimeError(f"post-update migration returned invalid output: {result.stdout.strip()}") from exc
    return payload if isinstance(payload, dict) else {"warnings": ["migration returned non-object payload"]}


# Both constructors use disposable runtime state. The installed checkpoint is
# verified separately so history size cannot determine the startup deadline.
_STARTUP_PROBE_TIMEOUT = 30.0
_FRESH_INTERPRETER_ALLOWANCE = 10.0


def _probe_messaging_platform_bootstrap(
    *,
    timeout: float = _STARTUP_PROBE_TIMEOUT,
    env_path: str | Path | None = None,
    checkpoint_path: str | Path | None = None,
) -> bool:
    env_arg = "" if env_path is None else str(env_path)
    checkpoint_arg = str(checkpoint_path or _default_checkpoint_path())
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys\n"
                "from pathlib import Path\n"
                "from tempfile import TemporaryDirectory\n"
                "from nullion.config import load_settings\n"
                "from nullion.messaging_runtime import build_messaging_runtime_service_from_settings\n"
                "from nullion.runtime_persistence import save_runtime_store\n"
                "from nullion.runtime_store import RuntimeStore\n"
                "from nullion.telegram_entrypoint import (\n"
                "    build_runtime_service_from_settings,\n"
                ")\n"
                "env_path = sys.argv[1] or None\n"
                "checkpoint_path = Path(sys.argv[2])\n"
                "settings = load_settings(env_path=env_path)\n"
                "checked = []\n"
                "with TemporaryDirectory(prefix='nullion-health-messaging-') as directory:\n"
                "    probe = Path(directory) / 'runtime.db'\n"
                "    save_runtime_store(RuntimeStore(), probe)\n"
                "    kwargs = dict(checkpoint_path=checkpoint_path, env_path=env_path, probe_checkpoint=probe)\n"
                "    if settings.telegram.bot_token:\n"
                "        build_runtime_service_from_settings(**kwargs)\n"
                "        checked.append('telegram')\n"
                "    if settings.slack.enabled:\n"
                "        from nullion.slack_app import _require_slack_settings\n"
                "        _require_slack_settings(settings)\n"
                "        checked.append('slack')\n"
                "    if settings.discord.enabled:\n"
                "        from nullion.discord_app import _require_discord_settings\n"
                "        _require_discord_settings(settings)\n"
                "        checked.append('discord')\n"
                "    if settings.phone.enabled:\n"
                # Not phone_link: its packages are loaded only by the running phone app, and may not be here yet.
                "        import nullion.phone_app\n"
                "        checked.append('phone')\n"
                "    if settings.slack.enabled or settings.discord.enabled or settings.phone.enabled:\n"
                "        build_messaging_runtime_service_from_settings(**kwargs)\n"
                "print('ok:' + (','.join(checked) if checked else 'none'))\n"
            ),
            env_arg,
            checkpoint_arg,
        ],
        capture_output=True,
        text=True,
        timeout=timeout,
        cwd=_src_dir(),
    )
    if result.returncode != 0:
        detail = (result.stderr or result.stdout).strip()
        log.warning("Messaging platform bootstrap probe failed: %s", detail)
        return False
    return "ok:" in result.stdout


def _probe_web_bootstrap(*, _warnings_out: list[str] | None = None) -> bool:
    """Validate freshly installed Web construction in its own bounded process."""
    # 1. Import + bootstrap check in a clean subprocess.  Importing only the
    # package is too weak: a broken app bootstrap can otherwise pass the update
    # health check and fail only after restart.
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "from pathlib import Path\n"
                "from tempfile import TemporaryDirectory\n"
                "from nullion.web_app import _build_runtime, _STARTUP_WARNINGS\n"
                "from nullion.runtime_persistence import save_runtime_store\n"
                "from nullion.runtime_store import RuntimeStore\n"
                "with TemporaryDirectory(prefix='nullion-health-web-') as directory:\n"
                "    probe = Path(directory) / 'runtime.db'\n"
                "    save_runtime_store(RuntimeStore(), probe)\n"
                "    runtime, orchestrator, registry = _build_runtime(probe_checkpoint=probe)\n"
                "# A missing model client is a warning, not a fatal error —\n"
                "# the runtime can still start; the user will see an error when they chat.\n"
                "if getattr(runtime, 'model_client', None) is None and not _STARTUP_WARNINGS:\n"
                "    print('PROVIDER_WARNING: No model provider configured. Set up a provider in Settings.')\n"
                "print('ok')\n"
            ),
        ],
        capture_output=True,
        text=True,
        timeout=_STARTUP_PROBE_TIMEOUT,
        cwd=_subprocess_cwd(),
    )
    # Collect any provider warnings emitted by _build_runtime.
    if _warnings_out is not None:
        for line in (result.stdout or "").splitlines():
            if line.startswith("PROVIDER_WARNING:"):
                _warnings_out.append(line.removeprefix("PROVIDER_WARNING:").strip())
    if result.returncode != 0 or "ok" not in result.stdout:
        log.warning("Import health check failed: %s", (result.stderr or result.stdout).strip())
        return False

    return True


def health_check(
    port: int = 8742,
    timeout: float = 10.0,
    *,
    require_web: bool = True,
    require_messaging: bool = True,
    env_path: str | Path | None = None,
    checkpoint_path: str | Path | None = None,
    _warnings_out: list[str] | None = None,
) -> bool:
    """Check independent bootstraps concurrently, including for older updaters.

    Run startup checks in parallel so an older updater's outer deadline still
    covers two independent constructors. Each check must succeed.
    """
    from concurrent.futures import ThreadPoolExecutor
    from nullion.runtime_persistence import check_runtime_checkpoint_readiness

    checkpoint = checkpoint_path or _default_checkpoint_path()
    with ThreadPoolExecutor(max_workers=3, thread_name_prefix="update-health") as pool:
        database_ready = pool.submit(check_runtime_checkpoint_readiness, checkpoint)
        web_bootstrap = pool.submit(_probe_web_bootstrap, _warnings_out=_warnings_out)
        messaging_bootstrap = (
            pool.submit(
                _probe_messaging_platform_bootstrap,
                timeout=_STARTUP_PROBE_TIMEOUT,
                env_path=env_path if env_path is not None else _default_env_path(),
                checkpoint_path=checkpoint,
            )
            if require_messaging
            else None
        )
        web_reachable = not require_web or _probe_web_status(port=port, timeout=timeout)
        try:
            database_ready.result()
        except (OSError, ValueError, sqlite3.Error) as exc:
            log.warning("Runtime database readiness check failed: %s", exc)
            return False
        readiness = []
        for surface, probe in (("Web", web_bootstrap), ("Messaging", messaging_bootstrap)):
            if probe is None:
                continue
            try:
                readiness.append(probe.result())
            except subprocess.TimeoutExpired as exc:
                log.warning("%s startup health check timed out after %.0f seconds", surface, exc.timeout)
                readiness.append(False)
    return web_reachable and all(readiness)


def fresh_health_check(
    port: int = 8742,
    timeout: float = 10.0,
    *,
    require_web: bool = True,
    require_messaging: bool = True,
    env_path: str | Path | None = None,
    checkpoint_path: str | Path | None = None,
    _warnings_out: list[str] | None = None,
) -> bool:
    """Run the installed updater's health check in a fresh Python process.

    After ``git pull`` and ``pip install -e .``, the current updater process is
    still executing the pre-update Python module.  Calling ``health_check()``
    directly would therefore use stale code.  This wrapper asks the freshly
    installed package to import and run its own health check.
    """
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys\n"
                "from nullion.updater import health_check\n"
                "port = int(sys.argv[1])\n"
                "timeout = float(sys.argv[2])\n"
                "require_web = sys.argv[3] == '1'\n"
                "require_messaging = sys.argv[4] == '1'\n"
                "env_path = sys.argv[5] or None\n"
                "checkpoint_path = sys.argv[6] or None\n"
                "warnings = []\n"
                "ok = health_check(\n"
                "    port=port,\n"
                "    timeout=timeout,\n"
                "    require_web=require_web,\n"
                "    require_messaging=require_messaging,\n"
                "    env_path=env_path,\n"
                "    checkpoint_path=checkpoint_path,\n"
                "    _warnings_out=warnings,\n"
                ")\n"
                "for w in warnings: print('PROVIDER_WARNING:', w)\n"
                "raise SystemExit(0 if ok else 1)\n"
            ),
            str(port),
            str(timeout),
            "1" if require_web else "0",
            "1" if require_messaging else "0",
            "" if env_path is None else str(env_path),
            "" if checkpoint_path is None else str(checkpoint_path),
        ],
        capture_output=True,
        text=True,
        # The startup processes and optional HTTP probe overlap. Allow
        # interpreter startup even when a child uses its full budget.
        timeout=max(_STARTUP_PROBE_TIMEOUT, timeout if require_web else 0) + _FRESH_INTERPRETER_ALLOWANCE,
        cwd=_src_dir(),
    )
    if _warnings_out is not None:
        for line in (result.stdout or "").splitlines():
            if line.startswith("PROVIDER_WARNING:"):
                _warnings_out.append(line.removeprefix("PROVIDER_WARNING:").strip())
    if result.returncode != 0:
        detail = (result.stderr or result.stdout).strip()
        if detail:
            log.warning("Fresh health check failed: %s", detail)
        return False
    return True


# ── Core updater ──────────────────────────────────────────────────────────────

class _UpdateWorkflowState(TypedDict, total=False):
    emit: Callable[[UpdateProgress], None] | None
    web_port: int
    ignore_check_failures: bool
    env_path: str | Path | None
    checkpoint_path: str | Path | None
    update_channel: str
    steps: list[UpdateProgress]
    snap: Path | None
    from_commit: str
    to_commit: str
    from_label: str
    to_label: str
    target: UpdateTarget | None
    web_was_reachable: bool
    result: UpdateResult


def _update_emit(state: _UpdateWorkflowState, step: str, message: str, ok: bool = True) -> list[UpdateProgress]:
    progress = UpdateProgress(step=step, message=message, ok=ok, version=str(state.get("to_label") or ""))
    emit = state.get("emit")
    if emit:
        emit(progress)
    log.info("[%s] %s", step, message)
    return [*state.get("steps", []), progress]


async def _update_run_blocking(func):
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, func)


async def _update_fetch_node(state: _UpdateWorkflowState) -> dict[str, object]:
    steps = list(state.get("steps", []))
    from_commit = ""
    from_label = ""
    to_label = ""
    update_channel = str(state.get("update_channel") or "release")
    try:
        from_commit = _current_commit()
        channel_label = "repository commit" if update_channel == "hash" else "release"
        state = {**state, "steps": steps}
        steps = _update_emit(state, "fetch", f"Checking for {channel_label} updates...")
        target = await _update_run_blocking(lambda: _update_target(update_channel))
        to_commit = target.commit
        from_label = await _update_run_blocking(lambda: _version_label("HEAD"))
        to_label = target.label
        relation = await _update_run_blocking(lambda: _commit_relation(from_commit, to_commit))
        state = {**state, "steps": steps}
        if relation == "current" or (relation == "ahead" and target.channel == "hash"):
            if target.channel == "release":
                message = f"Already on latest release {to_label} at {from_label}."
            else:
                suffix = "" if relation == "current" else " Local checkout is ahead of origin/main."
                message = f"Already up to date at {from_label}.{suffix}"
            steps = _update_emit(state, "fetch", message)
            return {
                "steps": steps,
                "from_commit": from_commit,
                "to_commit": to_commit,
                "from_label": from_label,
                "to_label": to_label,
                "target": target,
                "result": UpdateResult(
                    success=True,
                    from_version=from_label,
                    to_version=from_label,
                    from_commit=from_commit,
                    to_commit=from_commit,
                    steps=steps,
                ),
            }
        if relation == "ahead" and target.channel == "release":
            steps = _update_emit(
                state,
                "fetch",
                f"Local checkout is ahead of release {to_label}; source will be reset to the shipped release.",
            )
            state = {**state, "steps": steps}
        if relation == "diverged":
            steps = _update_emit(state, "fetch", "Update history changed; source will be reset after backup.")
            state = {**state, "steps": steps}
        steps = _update_emit(state, "fetch", f"Update available: {from_label} -> {to_label}")
    except Exception as exc:
        state = {**state, "steps": steps}
        steps = _update_emit(state, "fetch", f"Could not check for updates: {exc}", ok=False)
        return {"steps": steps, "result": UpdateResult(success=False, error=str(exc), steps=steps)}
    web_was_reachable = _probe_web_status(port=int(state.get("web_port") or 8742), timeout=1.0)
    return {
        "steps": steps,
        "from_commit": from_commit,
        "to_commit": to_commit,
        "from_label": from_label,
        "to_label": to_label,
        "target": target,
        "web_was_reachable": web_was_reachable,
    }


def _update_route_after_node(state: _UpdateWorkflowState) -> str:
    return END if state.get("result") is not None else "wait"


# Running work gets this long to finish before the update gives up.
_WAIT_SECONDS, _WAIT_POLL_SECONDS = 600, 1.0
# Requests that came in during the installation get this long before the restart cuts them off.
_LATE_REQUEST_SECONDS = 120


def _job_store(checkpoint_path) -> Path | None:
    path = Path(checkpoint_path or _default_checkpoint_path())
    return path if path.suffix.lower() in {".db", ".sqlite", ".sqlite3"} and path.is_file() else None


def _running_work(store: Path | None) -> str:
    """What a restart would cut off, in words. Requests are known only if this process answers them."""
    from nullion.cron_scheduler_state import running_jobs
    from nullion.turn_dispatch_graph import running_requests

    counts = (len(running_jobs(store)) if store else 0, "scheduled task"), (running_requests(), "request")
    return " and ".join(f"{count} {name}{'' if count == 1 else 's'}" for count, name in counts if count)


async def _update_wait_node(state: _UpdateWorkflowState) -> dict[str, object]:
    """Let running work finish before any file changes. Running code that loads a replaced file mixes old and new code."""
    from nullion.cron_scheduler_state import begin_update

    steps = list(state.get("steps", []))
    store = _job_store(state.get("checkpoint_path"))

    def stopped(error: str, **why: bool) -> dict[str, object]:
        said = _update_emit({**state, "steps": steps}, "wait", error, ok=False)
        return {"steps": said, "result": UpdateResult(success=False, error=error, steps=said, **why,
            from_version=str(state.get("from_label") or ""), to_version=str(state.get("to_label") or ""))}

    try:
        if store and not await _update_run_blocking(lambda: begin_update(store)):
            return stopped("Another update is running. Nothing was changed.", already_running=True)
        deadline = time.monotonic() + _WAIT_SECONDS
        said = ""
        while work := await _update_run_blocking(lambda: _running_work(store)):
            if time.monotonic() >= deadline:
                return stopped(f"Still running: {work}. Nothing was changed.", busy=True)
            if work != said:
                steps = _update_emit({**state, "steps": steps}, "wait", f"Waiting for {work} to finish...")
                said = work
            await asyncio.sleep(_WAIT_POLL_SECONDS)
    except (OSError, sqlite3.Error) as exc:
        return stopped(f"Could not check for running tasks: {exc}. Nothing was changed.")
    return {"steps": steps}


def _update_route_after_wait(state: _UpdateWorkflowState) -> str:
    return END if state.get("result") is not None else "snapshot"


async def _update_snapshot_node(state: _UpdateWorkflowState) -> dict[str, object]:
    steps = list(state.get("steps", []))
    snap: Path | None = None
    from_label = str(state.get("from_label") or "")
    to_label = str(state.get("to_label") or "")
    try:
        state = {**state, "steps": steps}
        steps = _update_emit(state, "snapshot", f"Saving backup of current version ({from_label})...")
        rollback_ref: str | None = None
        rollback_label: str | None = None
        if str(state.get("update_channel") or "release") == "release":
            rollback_ref = await _update_run_blocking(_release_rollback_ref_for_snapshot)
            if rollback_ref:
                rollback_label = await _update_run_blocking(lambda: _version_label(rollback_ref))
                if rollback_label and rollback_label != from_label:
                    state = {**state, "steps": steps}
                    steps = _update_emit(
                        state,
                        "snapshot",
                        f"Rollback target normalized to release {rollback_label}.",
                    )
        snap = await _update_run_blocking(lambda: snapshot(rollback_ref=rollback_ref, rollback_label=rollback_label))
        checkpoint = state.get("checkpoint_path") or _default_checkpoint_path()
        try:
            await _update_run_blocking(lambda: _copy_database_in_use(checkpoint))
        except (OSError, sqlite3.Error) as exc:
            log.warning("Pre-update runtime database backup failed: %s", exc)
            state = {**state, "steps": steps}
            steps = _update_emit(state, "snapshot", f"Runtime database backup could not be saved: {exc}", ok=False)
        state = {**state, "steps": steps}
        steps = _update_emit(state, "snapshot", f"Backup saved to {snap.name}")
    except Exception as exc:
        state = {**state, "steps": steps}
        steps = _update_emit(state, "snapshot", f"Could not create backup: {exc}", ok=False)
        return {
            "steps": steps,
            "snap": snap,
            "result": UpdateResult(
                success=False,
                from_version=from_label,
                to_version=to_label,
                from_commit=str(state.get("from_commit") or ""),
                to_commit=str(state.get("to_commit") or ""),
                error=str(exc),
                snapshot_path=str(snap) if snap else "",
                steps=steps,
            ),
        }
    return {"steps": steps, "snap": snap}


def _update_route_after_snapshot(state: _UpdateWorkflowState) -> str:
    return END if state.get("result") is not None else "apply"


async def _update_apply_node(state: _UpdateWorkflowState) -> dict[str, object]:
    steps = list(state.get("steps", []))
    snap = state.get("snap")
    from_label = str(state.get("from_label") or "")
    to_label = str(state.get("to_label") or "")
    target = state.get("target")
    update_channel = str(state.get("update_channel") or "release")
    try:
        target_ref = target.ref if target is not None else "origin/main"
        apply_label = "latest repository commit" if update_channel == "hash" else "latest release"
        state = {**state, "steps": steps}
        steps = _update_emit(state, "apply", f"Applying {apply_label}...")
        # A checkout that is ahead of the shipped release goes back to it.
        if not await _update_run_blocking(lambda: _return_secrets_for(target_ref)):
            raise RuntimeError("the keys and tokens could not be written back for the older version. Nothing was changed.")
        code, out = await _update_run_blocking(lambda: _git("reset", "--hard", target_ref))
        if code != 0:
            raise RuntimeError(f"git reset failed: {out}")
        code, out = await _update_run_blocking(lambda: _git("clean", "-fd"))
        if code != 0:
            raise RuntimeError(f"git clean failed: {out}")

        state = {**state, "steps": steps}
        steps = _update_emit(state, "apply", "Installing updated dependencies...")
        src    = _src_dir()
        install_result = await _update_run_blocking(lambda: _install_updated_dependencies(src))
        if install_result.returncode != 0:
            raise RuntimeError(f"pip install failed: {install_result.stderr}")
        await _update_run_blocking(_verify_pdf_runtime_dependencies)
        steps = _update_emit({**state, "steps": steps}, "apply", "Preparing browser runtime...")
        await _update_run_blocking(_install_playwright_chromium)

        state = {**state, "steps": steps}
        steps = _update_emit(state, "apply", "Update installed.")
    except Exception as exc:
        state = {**state, "steps": steps}
        steps = _update_emit(state, "apply", f"Update failed: {exc}", ok=False)
        state = {**state, "steps": steps}
        steps = _update_emit(state, "rollback", "Rolling back to previous version...")
        ok = await _update_run_blocking(lambda: rollback(snap))
        msg = "Rollback successful. Previous version restored." if ok else "Rollback also failed — check logs."
        state = {**state, "steps": steps}
        steps = _update_emit(state, "rollback", msg, ok=ok)
        return {
            "steps": steps,
            "result": UpdateResult(
                success=False,
                rolled_back=ok,
                from_version=from_label,
                to_version=to_label,
                from_commit=str(state.get("from_commit") or ""),
                to_commit=str(state.get("to_commit") or ""),
                error=str(exc),
                snapshot_path=str(snap) if snap else "",
                steps=steps,
            ),
        }
    return {"steps": steps}


def _update_route_after_apply(state: _UpdateWorkflowState) -> str:
    return END if state.get("result") is not None else "migrate"


async def _update_migrate_node(state: _UpdateWorkflowState) -> dict[str, object]:
    steps = list(state.get("steps", []))
    snap = state.get("snap")
    from_label = str(state.get("from_label") or "")
    to_label = str(state.get("to_label") or "")
    state = {**state, "steps": steps}
    steps = _update_emit(state, "migrate", "Migrating local runtime data...")
    try:
        migration = await _update_run_blocking(
            lambda: fresh_post_update_migrations(
                env_path=state.get("env_path"),
                checkpoint_path=state.get("checkpoint_path") or _default_checkpoint_path(),
                install_dir=_install_dir(),
            ),
        )
    except Exception as exc:
        state = {**state, "steps": steps}
        steps = _update_emit(state, "migrate", f"Migration failed: {exc}", ok=False)
        if bool(state.get("ignore_check_failures", False)):
            return {"steps": steps}
        state = {**state, "steps": steps}
        steps = _update_emit(state, "rollback", "Rolling back to previous version...")
        ok = await _update_run_blocking(lambda: rollback(snap))
        msg = "Rollback successful. Previous version restored." if ok else "Rollback also failed — check logs."
        state = {**state, "steps": steps}
        steps = _update_emit(state, "rollback", msg, ok=ok)
        return {
            "steps": steps,
            "result": UpdateResult(
                success=False,
                rolled_back=ok,
                from_version=from_label,
                to_version=to_label,
                from_commit=str(state.get("from_commit") or ""),
                to_commit=str(state.get("to_commit") or ""),
                error=str(exc),
                snapshot_path=str(snap) if snap else "",
                steps=steps,
            ),
        }

    migrated_bits: list[str] = []
    if migration.get("credentials_imported"):
        migrated_bits.append("credentials")
    if migration.get("runtime_imported"):
        migrated_bits.append("runtime")
    if migration.get("memory_migrated"):
        migrated_bits.append("memory")
    deleted_credentials = bool(migration.get("credentials_json_deleted"))
    message = "Migration complete"
    if migrated_bits:
        message += f" ({', '.join(migrated_bits)} imported)"
    if deleted_credentials:
        message += "; plaintext credentials file removed"
    message += "."
    state = {**state, "steps": steps}
    steps = _update_emit(state, "migrate", message)
    for warning in migration.get("warnings") or []:
        state = {**state, "steps": steps}
        steps = _update_emit(state, "migrate", f"Warning: {warning}", ok=False)
    return {"steps": steps}


def _update_route_after_migrate(state: _UpdateWorkflowState) -> str:
    return END if state.get("result") is not None else "health"


async def _update_health_node(state: _UpdateWorkflowState) -> dict[str, object]:
    steps = list(state.get("steps", []))
    snap = state.get("snap")
    from_label = str(state.get("from_label") or "")
    to_label = str(state.get("to_label") or "")
    state = {**state, "steps": steps}
    steps = _update_emit(state, "health", "Running health check...")
    await asyncio.sleep(1)  # brief pause so imports can settle
    _health_warnings: list[str] = []
    try:
        healthy = await _update_run_blocking(
            lambda: fresh_health_check(
                port=int(state.get("web_port") or 8742),
                require_web=bool(state.get("web_was_reachable", False)),
                require_messaging=True,
                env_path=state.get("env_path"),
                checkpoint_path=state.get("checkpoint_path"),
                _warnings_out=_health_warnings,
            ),
        )
    except (subprocess.TimeoutExpired, OSError) as exc:
        log.warning("Post-update health probe could not complete: %s", type(exc).__name__)
        healthy = False

    if not healthy:
        if bool(state.get("ignore_check_failures", False)):
            steps = _update_emit(state, "health", "Health check failed — continuing because checks were ignored.", ok=False)
            state = {**state, "steps": steps}
            steps = _update_emit(state, "done", f"Nullion updated from {from_label} to {to_label} with failed checks ignored.")
            return {
                "steps": steps,
                "result": UpdateResult(
                    success=True,
                    rolled_back=False,
                    from_version=from_label,
                    to_version=to_label,
                    from_commit=str(state.get("from_commit") or ""),
                    to_commit=str(state.get("to_commit") or ""),
                    snapshot_path=str(snap) if snap else "",
                    steps=steps,
                ),
            }
        steps = _update_emit(state, "health", "Health check failed — rolling back.", ok=False)
        state = {**state, "steps": steps}
        steps = _update_emit(state, "rollback", "Rolling back to previous version...")
        ok = await _update_run_blocking(lambda: rollback(snap))
        msg = "Rollback successful. Previous version restored." if ok else "Rollback also failed — check logs."
        state = {**state, "steps": steps}
        steps = _update_emit(state, "rollback", msg, ok=ok)
        return {
            "steps": steps,
            "result": UpdateResult(
                success=False,
                rolled_back=ok,
                from_version=from_label,
                to_version=to_label,
                from_commit=str(state.get("from_commit") or ""),
                to_commit=str(state.get("to_commit") or ""),
                error="Health check failed after update.",
                snapshot_path=str(snap) if snap else "",
                steps=steps,
            ),
        }

    steps = _update_emit(state, "health", "Health check passed.")
    for _w in _health_warnings:
        state = {**state, "steps": steps}
        steps = _update_emit(state, "health", f"Warning: {_w}")
    state = {**state, "steps": steps}
    steps = _update_emit(state, "done", f"Nullion updated from {from_label} to {to_label}.")
    return {
        "steps": steps,
        "result": UpdateResult(
            success=True,
            from_version=from_label,
            to_version=to_label,
            from_commit=str(state.get("from_commit") or ""),
            to_commit=str(state.get("to_commit") or ""),
            snapshot_path=str(snap) if snap else "",
            steps=steps,
        ),
    }


@lru_cache(maxsize=1)
def _compiled_update_workflow_graph():
    graph = StateGraph(_UpdateWorkflowState)
    graph.add_node("fetch", _update_fetch_node)
    graph.add_node("wait", _update_wait_node)
    graph.add_node("snapshot", _update_snapshot_node)
    graph.add_node("apply", _update_apply_node)
    graph.add_node("migrate", _update_migrate_node)
    graph.add_node("health", _update_health_node)
    graph.add_edge(START, "fetch")
    graph.add_conditional_edges("fetch", _update_route_after_node, {"wait": "wait", END: END})
    graph.add_conditional_edges("wait", _update_route_after_wait, {"snapshot": "snapshot", END: END})
    graph.add_conditional_edges("snapshot", _update_route_after_snapshot, {"apply": "apply", END: END})
    graph.add_conditional_edges("apply", _update_route_after_apply, {"migrate": "migrate", END: END})
    graph.add_conditional_edges("migrate", _update_route_after_migrate, {"health": "health", END: END})
    graph.add_edge("health", END)
    return graph.compile()


def update_lock(*, wait_seconds: float = 0.0):
    """One update at a time for each installation, including its restart."""
    from nullion.entrypoint_guard import SingleInstanceLock
    import hashlib

    source = _src_dir().resolve()
    return SingleInstanceLock("update-" + hashlib.sha256(str(source).encode()).hexdigest()[:24],
                              lock_dir=source.parent / "locks", wait_seconds=wait_seconds)


def update_lock_is_free() -> bool:
    lock = update_lock()
    if free := lock.acquire():
        lock.release()
    return free


async def run_update(
    emit: Callable[[UpdateProgress], None] | None = None,
    web_port: int = 8742,
    ignore_check_failures: bool = False,
    env_path: str | Path | None = None,
    checkpoint_path: str | Path | None = None,
    update_channel: str = "release",
) -> UpdateResult:
    """Full update flow. Calls emit() for each step so callers can stream progress."""
    lock = update_lock()
    if not await asyncio.to_thread(lock.acquire):
        return UpdateResult(success=False, error="An update is already running for this installation.", already_running=True)
    try:
        task = asyncio.create_task(_run_update_locked(emit=emit, web_port=web_port,
            ignore_check_failures=ignore_check_failures, env_path=env_path,
            checkpoint_path=checkpoint_path, update_channel=update_channel))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            # Git/pip operations already running in a worker must reach a safe
            # terminal state before another process can acquire this lock.
            await task
            raise
    finally:
        lock.release()


def _code_digest() -> str:
    """The program files on disk. Two equal digests mean that nothing under the running program changed."""
    import hashlib

    found = hashlib.sha256()
    root = _src_dir() / "src" / "nullion"
    for path in sorted(root.rglob("*")):
        if path.is_file() and "__pycache__" not in path.parts:
            found.update(str(path.relative_to(root)).encode() + b"\0" + hashlib.sha256(path.read_bytes()).digest())
    return found.hexdigest()


def _end_hold(store: Path | None, restart_follows: bool) -> None:
    from nullion.cron_scheduler_state import end_update

    try:
        if store:
            end_update(store, restart_follows=restart_follows)
    except (OSError, sqlite3.Error):
        log.warning("The hold on scheduled tasks could not be ended. It ends with this process.", exc_info=True)


def _start_restart(result: UpdateResult, web_port: int, checkpoint_path) -> None:
    from nullion import update_restart

    try:
        update_restart.start({"from": result.from_version, "to": result.to_version if result.success else result.from_version,
            "commit": _current_commit_full(), "snapshot": result.snapshot_path if result.success else "",
            "checkpoint": str(checkpoint_path or _default_checkpoint_path()), "port": web_port})
    except OSError as exc:
        log.exception("The restart after the update could not start")
        result.success = result.rolled_back = result.restart_needed = False
        result.error = f"Nullion could not restart itself: {exc}"
        result.steps = [*result.steps, UpdateProgress("restart", result.error, ok=False)]


async def _run_update_locked(*, emit, web_port, ignore_check_failures, env_path, checkpoint_path, update_channel):
    encrypted_before = _secrets_are_encrypted()
    # Loaded before any file is replaced.
    from nullion import update_restart  # noqa: F401
    from nullion.turn_dispatch_graph import running_requests

    code_before = await asyncio.to_thread(_code_digest)
    restart_needed = False
    try:
        final_state = await _compiled_update_workflow_graph().ainvoke(
            {
                "emit": emit,
                "web_port": web_port,
                "ignore_check_failures": ignore_check_failures,
                "env_path": env_path,
                "checkpoint_path": checkpoint_path,
                "update_channel": update_channel,
                "steps": [],
            },
            config={"configurable": {"thread_id": f"update:{update_channel}"}},
        )
        result = final_state.get("result")
        # A rollback can bring back other files than the ones that run, for example a release instead of a changed copy.
        restart_needed = (isinstance(result, UpdateResult) and (result.success or result.rolled_back)
                          and await asyncio.to_thread(_code_digest) != code_before)
        deadline = time.monotonic() + _LATE_REQUEST_SECONDS
        while restart_needed and running_requests() and time.monotonic() < deadline:
            await asyncio.sleep(_WAIT_POLL_SECONDS)
    finally:
        await asyncio.to_thread(_end_hold, _job_store(checkpoint_path), restart_needed)
    if isinstance(result, UpdateResult):
        result.restart_needed = restart_needed
        if restart_needed:
            await asyncio.to_thread(_start_restart, result, web_port, checkpoint_path)
        if encrypted_before and not _secrets_are_encrypted():
            note = ("Keys and tokens are readable in the settings file again, because the older version needs them there. "
                    f"To encrypt them later: python -m nullion.env_secrets {_default_env_path()} --move")
            result.steps = _update_emit({"emit": emit, "steps": result.steps}, "secrets", note, ok=False)
            if not result.success:
                result.error = f"{result.error.rstrip('.')}. {note}"
        return result
    steps = list(final_state.get("steps") or [])
    return UpdateResult(success=False, error="Update workflow did not produce a result.", steps=steps)
