"""Browser plugin — auto-launch backend.

Tries to connect to an existing Chrome/Brave CDP session.
If none is running, launches Chrome automatically (visible window),
then connects via CDP so the user can watch.
Keeps visible-browser failures explicit; headless mode requires configuration.

Environment vars:
  NULLION_BROWSER_CDP_URL   override CDP URL (default: http://127.0.0.1:9222)
  NULLION_BROWSER_HEADLESS  set to "true" to force headless Playwright fallback
"""
from __future__ import annotations

import asyncio
import json
import os
import platform
import shutil
import socket
import subprocess
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from urllib.parse import urlparse, urlunparse
from urllib.request import urlopen

from nullion.plugins.browser_plugin.browser_config import browser_user_data_dir, _preferred_browser_kind


_CDP_PORT = 9222
# How long to wait for a browser that isn't open yet. While its process is visibly still
# starting, a late answer is better than none: a busy computer took 48 seconds.
BROWSER_START_SECONDS = 10
BROWSER_SLOW_START_SECONDS = 60
_DEFAULT_CDP_HOST = "127.0.0.1"
_CDP_FALLBACK_NOTICE = (
    "Could not connect to the shared browser through CDP; using Chromium instead. "
    "Authenticated browser session state from the shared browser is not available."
)

# Candidate Chrome/Chromium paths by platform
_CHROME_CANDIDATES: dict[str, list[str]] = {
    "Darwin": [
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
        "/Applications/Chromium.app/Contents/MacOS/Chromium",
        "/Applications/Brave Browser.app/Contents/MacOS/Brave Browser",
        "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
    ],
    "Linux": [
        "google-chrome",
        "google-chrome-stable",
        "chromium-browser",
        "chromium",
        "brave-browser",
        "brave",
    ],
    "Windows": [
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files\BraveSoftware\Brave-Browser\Application\brave.exe",
        # Installed for one person, as setup does it.
        os.path.expandvars(r"%LOCALAPPDATA%\BraveSoftware\Brave-Browser\Application\brave.exe"),
    ],
}


def _browser_kind_from_text(value: str | None) -> str | None:
    text = (value or "").lower()
    if "brave" in text:
        return "brave"
    if "microsoft edge" in text or "msedge" in text or "edge" in text:
        return "edge"
    if "chromium" in text:
        return "chromium"
    if "google chrome" in text or "chrome" in text:
        return "chrome"
    return None


def _candidate_matches_preference(candidate: str, preferred: str | None) -> bool:
    return not preferred or _browser_kind_from_text(candidate) == preferred


def _find_chrome() -> str | None:
    explicit_path = os.environ.get("NULLION_BROWSER_PATH", "").strip()
    if explicit_path:
        return explicit_path if (os.path.exists(explicit_path)
            and _candidate_matches_preference(explicit_path, _preferred_browser_kind())) else None

    system = platform.system()
    candidates = list(_CHROME_CANDIDATES.get(system, []))
    preferred = _preferred_browser_kind()
    if preferred:
        candidates = [candidate for candidate in candidates if _candidate_matches_preference(candidate, preferred)]

    installed = []
    for candidate in candidates:
        if os.path.isabs(candidate):
            if os.path.exists(candidate):
                installed.append(candidate)
        else:
            found = shutil.which(candidate)
            if found:
                installed.append(found)
    if not preferred and not os.environ.get('NULLION_BROWSER_USER_DATA_DIR', '').strip():
        # Older installations may have a saved managed login without an
        # explicit preferred-browser setting. Its runtime-owned directory key
        # identifies the browser; installed-app order does not identify it.
        saved = {}
        for candidate in installed:
            kind = _browser_kind_from_text(candidate)
            if kind:
                profile = browser_user_data_dir(kind)
                if any((profile / marker).is_file() for marker in
                        ('Local State', 'Default/Cookies', 'Default/Network/Cookies')):
                    saved.setdefault(str(profile.resolve()), candidate)
        if len(saved) == 1:
            return next(iter(saved.values()))
        if saved:
            return None  # Multiple saved identities need an explicit selection.
    return installed[0] if installed else None


def _cdp_url() -> str:
    from nullion.plugins.browser_plugin.backends.cdp_backend import normalized_cdp_url

    from nullion.plugins.browser_plugin.browser_config import shared_browser_cdp_url
    return normalized_cdp_url(shared_browser_cdp_url() or f"http://{_DEFAULT_CDP_HOST}:{_CDP_PORT}")


def _has_explicit_cdp_url() -> bool:
    return bool((os.environ.get("NULLION_BROWSER_CDP_URL") or "").strip()
        or (os.environ.get("NULLION_BROWSER_USE_CDP_URL") or "").strip())


def _cdp_url_for(host: str, port: int) -> str:
    parsed = urlparse(_cdp_url())
    if host in {"localhost", "::1"}:
        host = _DEFAULT_CDP_HOST
    return urlunparse(parsed._replace(netloc=f"{host}:{port}"))


def _cdp_endpoint() -> tuple[str, int]:
    from nullion.plugins.browser_plugin.backends.cdp_backend import cdp_endpoint_port
    endpoint = _cdp_url()
    parsed = urlparse(endpoint)
    host = parsed.hostname or _DEFAULT_CDP_HOST
    if host in {"localhost", "::1"}:
        host = _DEFAULT_CDP_HOST
    return host, cdp_endpoint_port(endpoint)


def _set_cdp_port(port: int) -> None:
    parsed = urlparse(_cdp_url())
    host = parsed.hostname or _DEFAULT_CDP_HOST
    if host in {"localhost", "::1"}:
        host = _DEFAULT_CDP_HOST
    os.environ["NULLION_BROWSER_CDP_URL"] = urlunparse(parsed._replace(netloc=f"{host}:{port}"))


def _cdp_port() -> int:
    return _cdp_endpoint()[1]


def _is_cdp_reachable() -> bool:
    """Quick TCP check — is something already listening on the CDP port?"""
    host, port = _cdp_endpoint()
    return _is_cdp_reachable_at(host, port)


def _is_cdp_reachable_at(host: str, port: int) -> bool:
    """Quick TCP check — is something already listening on a CDP port?"""
    try:
        with socket.create_connection((host, port), timeout=1):
            return True
    except OSError:
        return False


def _port_is_available(host: str, port: int) -> bool:
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind((host, port))
        return True
    except OSError:
        return False


def _next_available_cdp_port(start: int) -> int:
    host, _port = _cdp_endpoint()
    if host in {"::1", "localhost"}:
        host = _DEFAULT_CDP_HOST
    for port in range(max(start, 1024), max(start, 1024) + 50):
        if _port_is_available(host, port):
            return port
    raise RuntimeError("Could not find an available local CDP port for the selected browser.")


def _cdp_browser_kind_from_version_url(base_url: str) -> str | None:
    url = base_url.rstrip("/") + "/json/version"
    try:
        with urlopen(url, timeout=1) as response:
            payload = json.loads(response.read().decode("utf-8", errors="replace"))
    except Exception:
        return None
    if not isinstance(payload, dict):
        return None
    return _browser_kind_from_text(
        " ".join(
            str(payload.get(key) or "")
            for key in ("Browser", "User-Agent")
        )
    )


def _cdp_browser_kind_from_version() -> str | None:
    return _cdp_browser_kind_from_version_url(_cdp_url())


def _cdp_owner_browser_kind() -> str | None:
    """Best-effort local process owner check for the configured CDP port."""
    _host, port = _cdp_endpoint()
    return _cdp_owner_browser_kind_for_port(port)


def _cdp_listener_pids(port: int, *, ipv4_only: bool = False) -> set[int]:
    address = f"-i{'4' if ipv4_only else ''}TCP:{port}"
    try:
        lsof = subprocess.run(
            ["lsof", "-nP", address, "-sTCP:LISTEN", "-Fp"],
            check=False,
            capture_output=True,
            text=True,
            timeout=1,
        )
    except Exception:
        return set()
    return {
        int(line[1:].strip())
        for line in lsof.stdout.splitlines()
        if line.startswith("p") and line[1:].strip().isdigit()
    }


def _cdp_owner_browser_kind_for_port(port: int) -> str | None:
    """Best-effort local process owner check for a CDP port."""
    if platform.system() not in {"Darwin", "Linux"}:
        return None
    for pid in sorted(_cdp_listener_pids(port)):
        try:
            ps = subprocess.run(
                ["ps", "-p", str(pid), "-o", "comm="],
                check=False,
                capture_output=True,
                text=True,
                timeout=1,
            )
        except Exception:
            continue
        kind = _browser_kind_from_text(ps.stdout)
        if kind:
            return kind
    return None


def _running_cdp_matches_preference() -> bool:
    preferred = _preferred_browser_kind()
    if not preferred:
        return True
    running = _cdp_owner_browser_kind() or _cdp_browser_kind_from_version()
    return running is None or running == preferred


def _preferred_cdp_scan_ports(host: str, current_port: int) -> list[int]:
    configured_default = _CDP_PORT
    ports = [current_port, configured_default]
    ports.extend(range(configured_default + 1, configured_default + 50))
    seen: set[int] = set()
    ordered: list[int] = []
    for port in ports:
        if port in seen or not (1024 <= port <= 65535):
            continue
        seen.add(port)
        ordered.append(port)
    return ordered


def _find_reachable_preferred_cdp_port() -> int | None:
    preferred = _preferred_browser_kind()
    if not preferred:
        return None
    host, current_port = _cdp_endpoint()
    for port in _preferred_cdp_scan_ports(host, current_port):
        if not _is_cdp_reachable_at(host, port):
            continue
        base_url = _cdp_url_for(host, port)
        running = _cdp_owner_browser_kind_for_port(port) or _cdp_browser_kind_from_version_url(base_url)
        if running == preferred:
            return port
    return None


def _reuse_preferred_cdp_if_available() -> bool:
    # A configured CDP URL points at the browser/profile the operator set up.
    # Do not silently hop to another matching browser on an adjacent port; that
    # can attach the agent to a different logged-in session than the setup UI.
    if _has_explicit_cdp_url():
        return False
    port = _find_reachable_preferred_cdp_port()
    if port is None:
        return False
    _set_cdp_port(port)
    return True


_launched_proc: subprocess.Popen | None = None
# The last start per port and profile: its process and when it began.
_starts: dict[tuple[int, str], tuple[subprocess.Popen | None, float]] = {}


class ProcessListUnavailable(RuntimeError):
    """The running programs could not be listed, so a browser may or may not be starting."""


def _browser_profile_dir(chrome_path: str) -> str:
    kind = _browser_kind_from_text(chrome_path) or "chrome"
    return str(browser_user_data_dir(kind))


def _desktop_browser_commands(chrome_path: str):
    system = platform.system()
    if system == "Linux":
        expected_kind = _browser_kind_from_text(chrome_path)
        for process in Path("/proc").iterdir():
            if not process.name.isdecimal():
                continue
            try:
                args = (process / "cmdline").read_bytes().decode(errors="replace").split("\0")
            except OSError:
                continue
            # Distribution launchers can exec the installed binary at a different path.
            if args[0] == chrome_path or (expected_kind and _browser_kind_from_text(args[0]) == expected_kind):
                yield int(process.name), args[1:]
    elif system == "Darwin":
        try:
            processes = subprocess.run(
                ["ps", "-axww", "-o", "pid=", "-o", "command="],
                capture_output=True, text=True, timeout=3, check=True,
            )
        except (OSError, subprocess.SubprocessError) as error:
            raise ProcessListUnavailable("The running programs could not be listed") from error
        for line in processes.stdout.splitlines():
            parts = line.strip().split(maxsplit=1)
            if len(parts) == 2 and parts[0].isdigit() and parts[1].startswith(chrome_path + " "):
                yield int(parts[0]), ["--" + flag for flag in parts[1].split(" --")[1:]]


def _managed_profile_processes(chrome_path: str) -> list[tuple[int, int]]:
    expected_profile = Path(_browser_profile_dir(chrome_path)).resolve()
    matching = []
    for pid, arguments in _desktop_browser_commands(chrome_path):
        switches = {}
        for argument in arguments:
            name, separator, value = argument.partition("=")
            if separator and name.startswith("--"):
                switches[name[2:]] = value
        profile = switches.get("user-data-dir")
        port = switches.get("remote-debugging-port", "")
        if "type" in switches or not profile or Path(profile).resolve() != expected_profile or not port.isdigit():
            continue
        number = int(port)
        if 1024 <= number <= 65535:
            matching.append((pid, number))
    return matching


def _managed_profile_cdp_port(chrome_path: str) -> int | None:
    """Find the selected local application's exact saved profile, not a nearby login."""
    host, _port = _cdp_endpoint()
    if host not in {"127.0.0.1", "localhost", "::1"}:
        return None
    try:
        ports = {port for _, port in _managed_profile_processes(chrome_path) if _is_cdp_reachable_at(host, port)}
    except ProcessListUnavailable:
        return None
    return next(iter(ports)) if len(ports) == 1 else None


def _managed_cdp_launch_flags(host: str) -> list[str]:
    return ["--remote-debugging-address=127.0.0.1"] if host in {"127.0.0.1", "localhost", "::1"} else []


def _managed_profile_starting(chrome_path: str, port: int) -> bool | None:
    """The saved profile is already open for this port, but does not answer yet. None if that is unknown."""
    try:
        return any(number == port for _, number in _managed_profile_processes(chrome_path))
    except ProcessListUnavailable:
        return None


@contextmanager
def _browser_launch_lock(host: str, port: int):
    """One start at a time per port, also between processes and after a cancelled request."""
    from hashlib import sha256
    from portalocker import Lock
    from ..browser_config import local_desktop_resource, nullion_runtime_home

    endpoint = f"http://{host}:{port}"
    resource = local_desktop_resource(endpoint) or endpoint
    lock_root = nullion_runtime_home() / "browser-launch-locks"
    lock_root.mkdir(parents=True, exist_ok=True)
    with Lock(str(lock_root / (sha256(resource.encode()).hexdigest() + ".lock")), timeout=BROWSER_SLOW_START_SECONDS + 1):
        yield


def _start_abandoned(stopped: threading.Event | None, deadline: float | None):
    """A running thread is not cancelled when its awaiting task is cancelled."""
    from nullion.tools import tool_execution_cancelled

    return lambda: ((stopped is not None and stopped.is_set()) or tool_execution_cancelled()
                    or (deadline is not None and time.monotonic() >= deadline))


def _start_browser_once(launch, *, starting, reachable, abandoned=lambda: False, key=None) -> bool:
    """Wait for a browser that is still starting. Start one only while none is.

    Starting it again would open another window. One that was closing may be gone a moment later.
    While the running programs cannot be listed, a browser started moments ago counts as still starting.
    """
    began = next_check = time.monotonic()
    process, started_at = _starts.get(key, (None, None))
    launched, opening, unknown = False, False, False
    while not abandoned():
        now = time.monotonic()
        if now >= next_check:
            opening = process is not None and process.poll() is None
            if not opening:
                opening = starting()
                if unknown := opening is None:
                    opening = started_at is not None and 0 <= now - started_at < 2 * BROWSER_SLOW_START_SECONDS
            # Ask again for a few seconds before starting one without knowing what is running.
            wait = not opening and unknown and now - began < BROWSER_START_SECONDS / 2
            if not opening and not launched and not wait and not abandoned():
                process, launched, started_at = launch(), True, now
                if key is not None:
                    _starts[key] = (process, started_at)
            next_check = now + 1
        if reachable():
            return True
        waited = now - began
        if waited >= (BROWSER_SLOW_START_SECONDS if opening else BROWSER_START_SECONDS):
            return False
        time.sleep(.2)
    return False


def _launch_chrome(chrome_path: str, *, stopped: threading.Event | None = None, deadline: float | None = None) -> None:
    if _is_cdp_reachable() and _running_cdp_matches_preference():
        return  # already running
    if _reuse_preferred_cdp_if_available():
        return
    managed_port = _managed_profile_cdp_port(chrome_path)
    if managed_port is not None:
        _set_cdp_port(managed_port)
        return
    if _is_cdp_reachable():
        _set_cdp_port(_next_available_cdp_port(_cdp_port() + 1))

    user_data_dir = _browser_profile_dir(chrome_path)
    os.makedirs(user_data_dir, exist_ok=True)
    port = _cdp_port()

    args = [
        chrome_path,
        f"--remote-debugging-port={port}",
        f"--user-data-dir={user_data_dir}",
        "--no-first-run",
        "--no-default-browser-check",
        "--disable-default-apps",
        *_managed_cdp_launch_flags(_cdp_endpoint()[0]),
    ]

    def launch():
        global _launched_proc
        _launched_proc = subprocess.Popen(
            args,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        return _launched_proc

    with _browser_launch_lock(_cdp_endpoint()[0], port):
        # Another request may have started it while this one waited.
        if _is_cdp_reachable() and _running_cdp_matches_preference():
            return
        if _start_browser_once(launch, starting=lambda: _managed_profile_starting(chrome_path, port),
                               reachable=_is_cdp_reachable, abandoned=_start_abandoned(stopped, deadline),
                               key=(port, str(user_data_dir))):
            return

    raise RuntimeError(
        f"Launched Chrome but CDP port {port} never opened. "
        "Try setting NULLION_BROWSER_CDP_URL if Chrome uses a different port."
    )


async def prepare_desktop_browser(endpoint: str, *, deadline: float | None = None) -> bool:
    """Don't start a desktop browser for an abandoned worker or connection."""
    stopped = threading.Event()
    try:
        return await asyncio.to_thread(reopen_configured_desktop_browser, endpoint,
                                       stopped=stopped, deadline=deadline)
    finally:
        stopped.set()


def reopen_configured_desktop_browser(endpoint: str, *, stopped: threading.Event | None = None,
                                     deadline: float | None = None) -> bool:
    """Restart an existing local agent profile without changing its endpoint.

    Explicit remote connections remain attach-only. A missing local browser
    can reuse its configured installed application and existing saved profile.
    Never scan ports, replace profiles, or launch a headless substitute here.
    """
    from ..browser_config import local_desktop_resource
    from ..browser_resources import desktop_browser_environment

    resource = local_desktop_resource(endpoint)
    if not resource or os.environ.get("NULLION_BROWSER_HEADLESS", "").strip().lower() == "true":
        return False
    parsed = urlparse(resource)
    host, port = parsed.hostname, parsed.port
    if _is_cdp_reachable_at(host, port):
        return False
    executable = _find_chrome()
    if not executable or not _candidate_matches_preference(executable, _preferred_browser_kind()):
        return False
    profile = Path(_browser_profile_dir(executable))
    if not profile.is_dir():
        return False  # Do not replace an external or not-yet-configured profile.
    with _browser_launch_lock(host, port):
        if _is_cdp_reachable_at(host, port):
            return True
        # A launch lock may outlast the caller.
        abandoned = _start_abandoned(stopped, deadline)
        if abandoned():
            return False
        def launch():
            return subprocess.Popen([executable, f"--remote-debugging-port={port}", f"--user-data-dir={profile}",
                "--no-first-run", "--no-default-browser-check", "--disable-default-apps", *_managed_cdp_launch_flags(host)],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True,
                env=desktop_browser_environment())

        return _start_browser_once(launch, starting=lambda: _managed_profile_starting(executable, port),
                                   reachable=lambda: _is_cdp_reachable_at(host, port), abandoned=abandoned,
                                   key=(port, str(profile)))


class AutoBackend:
    """Auto-launch browser backend.

    On first use:
      1. If CDP port is already open → attach via CDP (user sees it)
      2. Elif Chrome/Brave found → launch it with --remote-debugging-port, attach
      3. Else → report the visible-browser connection failure

    Subsequent calls reuse the same browser.
    """

    BACKEND_NAME = "auto"

    def __init__(self) -> None:
        self._backend: Any = None
        self._lock = asyncio.Lock()
        self._connection_notice: str | None = None
        self._start_deadline: float | None = None

    def connection_notice(self) -> str | None:
        return self._connection_notice

    def _use_playwright_fallback(self) -> Any:
        if os.environ.get("NULLION_BROWSER_HEADLESS", "").lower() != "true":
            raise ConnectionError(
                "The visible agent browser is unavailable. Reopen the agent browser and retry. "
                "Its saved profile has been preserved; no replacement headless browser was opened."
            )
        self._connection_notice = _CDP_FALLBACK_NOTICE
        self._backend = self._make_playwright()
        return self._backend

    @staticmethod
    def _is_cdp_backend(backend: Any) -> bool:
        return str(getattr(backend, "BACKEND_NAME", "") or "").strip().lower() == "cdp"

    async def _call(self, method_name: str, *args, **kwargs):
        backend = await self._ensure_backend()
        try:
            return await getattr(backend, method_name)(*args, **kwargs)
        except Exception as error:
            if self._is_cdp_backend(backend):
                from nullion.plugins.browser_plugin.backends.cdp_backend import cdp_endpoint_port
                endpoint = getattr(backend, '_cdp_url', None)
                parsed = urlparse(endpoint) if endpoint else None
                reachable = (_is_cdp_reachable_at(parsed.hostname, cdp_endpoint_port(endpoint))
                    if parsed and parsed.hostname else _is_cdp_reachable())
                if not reachable:
                    raise ConnectionError("The configured browser disconnected") from error
            raise

    async def browser_task_connection(self, session_id):
        backend = await self._ensure_backend()
        endpoint = getattr(backend, '_cdp_url', None)
        # A resolved local backend must not be interpreted as an unresolved
        # connection and rediscovered from the process environment by a worker.
        return (endpoint, True) if self._is_cdp_backend(backend) and endpoint else (None, False)

    async def reconnect(self, session_id=None):
        if self._backend is not None and self._is_cdp_backend(self._backend):
            await self._backend.reconnect(session_id)
        else:
            self._backend = None
            await self._ensure_backend(retry=True)

    async def _ensure_backend(self, *, retry: bool = False) -> Any:
        async with self._lock:
            if self._backend is not None:
                return self._backend

            force_headless = os.environ.get("NULLION_BROWSER_HEADLESS", "").lower() == "true"

            if not force_headless:
                # 1. CDP already reachable?
                if _is_cdp_reachable() and _running_cdp_matches_preference():
                    self._connection_notice = None
                    self._backend = self._make_cdp()
                    return self._backend
                if _reuse_preferred_cdp_if_available():
                    self._connection_notice = None
                    self._backend = self._make_cdp()
                    return self._backend

                # 2. Launch Chrome if available
                chrome = _find_chrome()
                if chrome:
                    now = time.monotonic()
                    if not retry or self._start_deadline is None:
                        # A second try shares this time, so the user is asked before the read itself ends.
                        self._start_deadline = now + BROWSER_SLOW_START_SECONDS
                    if now >= self._start_deadline:
                        return self._use_playwright_fallback()
                    stopped = threading.Event()
                    try:
                        await asyncio.to_thread(_launch_chrome, chrome, stopped=stopped, deadline=self._start_deadline)
                    except Exception:
                        return self._use_playwright_fallback()
                    finally:
                        stopped.set()
                    self._connection_notice = None
                    self._backend = self._make_cdp()
                    return self._backend

            # 3. Headless Playwright fallback
            if force_headless:
                self._connection_notice = None
                self._backend = self._make_playwright()
                return self._backend
            return self._use_playwright_fallback()

    def _make_cdp(self) -> Any:
        from nullion.plugins.browser_plugin.backends.cdp_backend import CDPBackend
        return CDPBackend()

    def _make_playwright(self) -> Any:
        from nullion.plugins.browser_plugin.backends.playwright_backend import PlaywrightBackend
        # Fallback belongs to this backend instance. Changing the environment
        # also changes BrowserTools' session routing during the same request.
        return PlaywrightBackend(headless=True)

    # ── Delegate all BrowserBackend protocol methods ──────────────────────────

    async def open(self, session_id: str) -> str:
        return await self._call("open", session_id)

    async def share_session_context(self, parent: str, child: str) -> None:
        import inspect
        backend = await self._ensure_backend()
        share = getattr(backend, "share_session_context", None)
        if share is not None:
            pending = share(parent, child)
            if inspect.isawaitable(pending):
                await pending

    async def navigate(self, session_id: str, url: str) -> str:
        return await self._call("navigate", session_id, url)

    async def click(self, session_id: str, selector: str, **kwargs) -> None:
        await self._call("click", session_id, selector, **kwargs)

    async def click_element(self, session_id: str, target: dict[str, Any], **kwargs) -> None:
        await self._call("click_element", session_id, target, **kwargs)

    async def type_text(self, session_id: str, selector: str, text: str) -> None:
        await self._call("type_text", session_id, selector, text)

    async def type_field(self, session_id: str, target: dict[str, Any], text: str) -> None:
        await self._call("type_field", session_id, target, text)

    async def capture_text_scope(self, session_id: str, selector: str, script: str):
        return await self._call("capture_text_scope", session_id, selector, script)

    async def extract_text(self, session_id: str, selector: str | None) -> str:
        return await self._call("extract_text", session_id, selector)

    async def screenshot(self, session_id: str, mode: str = "auto"):
        return await self._call("screenshot", session_id, mode=mode)

    async def scroll(self, session_id: str, direction: str, amount: int) -> None:
        await self._call("scroll", session_id, direction, amount)

    async def wait_for(
        self,
        session_id: str,
        selector: str | None,
        url_pattern: str | None,
        text: str | None,
        timeout: float,
    ) -> None:
        try:
            await self._call("wait_for", session_id, selector, url_pattern, text, timeout)
        except TypeError:
            await self._call("wait_for", session_id, selector, url_pattern, timeout)

    async def find(self, session_id: str, selector: str) -> list[dict[str, str]]:
        return await self._call("find", session_id, selector)

    async def wait_for_document_load(self, session_id, timeout, *, controls=False):
        return await self._call("wait_for_document_load", session_id, timeout, controls=controls)

    async def watch_new_pages(self, session_id: str, script: str):
        return await self._call("watch_new_pages", session_id, script)

    async def run_js(self, session_id: str, script: str) -> Any:
        return await self._call("run_js", session_id, script)

    async def select_native_option(self, session_id: str, element_id: str, expected_text: str, *, page=None):
        backend = await self._ensure_backend()
        select = getattr(backend, "select_native_option", None)
        return await select(session_id, element_id, expected_text, page=page) if callable(select) else None

    async def post_saved_form(self, session_id, source_url, submission, option_value):
        return await self._call("post_saved_form", session_id, source_url, submission, option_value)

    async def start_action_observation(self, session_id: str):
        return await self._call("start_action_observation", session_id)

    async def close_session(self, session_id: str) -> None:
        if self._backend:
            return await self._backend.close_session(session_id)
        return False

    async def shutdown(self) -> None:
        if self._backend:
            await self._backend.shutdown()
        global _launched_proc
        if _launched_proc is not None:
            try:
                _launched_proc.terminate()
            except Exception:
                pass
            _launched_proc = None
