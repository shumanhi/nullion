from __future__ import annotations

import atexit
import pathlib
import shutil
import sys
import os
import tempfile
import threading

from hypothesis import settings
import pytest


# The first example also pays for imports, and a busy machine slows every one. Speed has its own tests.
settings.register_profile("nullion", deadline=None)
settings.load_profile("nullion")

APP_ROOT = pathlib.Path(
    os.environ.get(
        "NULLION_APP_REPO",
        (pathlib.Path(__file__).resolve().parents[1] if (pathlib.Path(__file__).resolve().parents[1] / "src/nullion").is_dir()
         else pathlib.Path(__file__).resolve().parents[3] / "nullion"),
    )
).resolve()
os.chdir(APP_ROOT)
sys.path.insert(0, str(APP_ROOT / "src"))
sys.path.insert(0, str(APP_ROOT))

# Without its own home, a test would save its chats in the history of the Nullion installed on this computer.
_installed = [pathlib.Path.home() / name for name in (".nullion", ".nullion-stage", ".nullion-test")]
_chosen_home = pathlib.Path(os.environ.get("NULLION_HOME") or _installed[0]).expanduser().resolve()
if any(home.exists() for home in _installed) and _chosen_home in [home.resolve() for home in _installed]:
    # The live stage tests read this on purpose.
    os.environ.setdefault("NULLION_LIVE_RUNTIME_DB", str(_installed[1] / "runtime.db"))
    _test_home = str(pathlib.Path(tempfile.mkdtemp(prefix="nullion-test-home-")).resolve())
    os.environ["HOME"] = _test_home
    os.environ.pop("NULLION_HOME", None)
    atexit.register(shutil.rmtree, _test_home, ignore_errors=True)

# Refuse mixed-checkout validation instead of silently importing another lane.
import nullion
if pathlib.Path(nullion.__file__).resolve().parent != (APP_ROOT / 'src/nullion').resolve():
    raise RuntimeError('Test runtime imported a different Nullion source checkout')


@pytest.fixture(autouse=True)
def _isolate_nullion_data_dir(monkeypatch, tmp_path):
    # Settings routes deliberately update os.environ. Those writes bypass
    # monkeypatch and must not disable capabilities in subsequent tests.
    original_environment = dict(os.environ)
    monkeypatch.setenv("NULLION_DATA_DIR", str(tmp_path / "nullion-data"))
    # Many workflow tests read the saved timings as evidence. New installs have them off,
    # see tests/test_detailed_logging_setting.py.
    monkeypatch.setenv("NULLION_LATENCY_TRACE_ENABLED", "true")
    # Migration tests must not download a browser. Tests of an update from an
    # old release remove this again.
    monkeypatch.setenv("NULLION_UPDATE_PREPARED", "1")
    yield
    monkeypatch.undo()
    os.environ.clear()
    os.environ.update(original_environment)


@pytest.fixture(autouse=True)
def isolate_test_preferences(tmp_path, monkeypatch, _isolate_nullion_data_dir):
    from nullion import preferences
    # Consent/settings tests must never change the next test's policy.
    # Isolate units as well as product E2E, even after an earlier import.
    monkeypatch.setattr(preferences, "_PREFS_PATH", tmp_path / "preferences.json")
    yield


@pytest.fixture(autouse=True)
def _isolate_saved_connections(tmp_path, monkeypatch, _isolate_nullion_data_dir):
    from nullion import connections
    # The path is chosen when the module loads, so another home does not move it. A connection that one test
    # saved would otherwise give every later test connector tools.
    monkeypatch.setattr(connections, "_CONNECTIONS_PATH", tmp_path / "saved-connections" / "connections.json")
    yield


@pytest.fixture(autouse=True)
def _reset_browser_policy(monkeypatch, _isolate_nullion_data_dir):
    # The app reads its browser safety settings once per process. Without this,
    # the first browser test decides which sites every later test can open.
    browser_policy = sys.modules.get("nullion.plugins.browser_plugin.browser_policy")
    if browser_policy is not None:
        monkeypatch.setattr(browser_policy, "_default_policy", None)
    # A test server can get the port that Nullion's own server had in the test before.
    own_pages = sys.modules.get("nullion.plugins.browser_plugin.own_pages")
    if own_pages is not None:
        monkeypatch.setattr(own_pages, "_answers", {})
    # A tab that one test left open for the person is known to the whole process, so the next test would avoid its own tabs.
    # Other modules hold the same set, so it is emptied and not replaced.
    cdp_backend = sys.modules.get("nullion.plugins.browser_plugin.backends.cdp_backend")
    if cdp_backend is not None:
        cdp_backend.TABS_FOR_THE_PERSON.clear()
    # A search engine that refused one test's request must not be skipped in the next.
    browser_config = sys.modules.get("nullion.plugins.browser_plugin.browser_config")
    if browser_config is not None:
        monkeypatch.setattr(browser_config, "_refused_until", {})
        monkeypatch.setattr(browser_config, "_empty_until", {})
        monkeypatch.setattr(browser_config, "_rests_read", None)
        browser_config._rests_file().unlink(missing_ok=True)
    yield


@pytest.fixture(autouse=True)
def _close_test_timers(monkeypatch, _isolate_nullion_data_dir):
    # Timers resolve patched functions when they fire. They must finish or
    # be cancelled while their originating test's patches are still active.
    timers = []
    snapshots = []
    timer_type = threading.Timer
    original_start = threading.Thread.start

    def start(thread, *args, **kwargs):
        result = original_start(thread, *args, **kwargs)
        if isinstance(thread, timer_type):
            timers.append(thread)
        if getattr(thread, 'name', '') == 'runtime-checkpoint':
            snapshots.append(thread)
        return result

    monkeypatch.setattr(threading.Thread, "start", start)
    yield
    for timer in timers:
        timer.cancel()
        timer.join(timeout=3)
        assert not timer.is_alive(), "Test timer did not stop before restoring patches"
    for worker in snapshots:
        worker.join(timeout=5)
        assert not worker.is_alive(), 'Snapshot worker outlived its originating test patches'


@pytest.fixture(autouse=True)
def _block_live_restart_side_effects(monkeypatch):
    from nullion import desktop_entrypoint, service_control

    monkeypatch.setattr(desktop_entrypoint, "schedule_desktop_reload", lambda **kwargs: None)

    def blocked_service_command(args, *, timeout=15.0):  # noqa: ANN001, ARG001
        raise AssertionError(f"test attempted to run a live managed-service command: {args!r}")

    monkeypatch.setattr(service_control, "_run", blocked_service_command)


@pytest.fixture(autouse=True)
def _close_test_playwright_drivers(monkeypatch, _isolate_nullion_data_dir):
    """Each container test owns its newly launched Playwright driver processes.

    Some backend tests deliberately leave a session open. Retaining those
    drivers across thousands of cases exhausts the runner and corrupts later
    latency/browser results. Never touch borrowed or pre-existing browsers.
    """
    if not sys.platform.startswith('linux') or not pathlib.Path('/.dockerenv').exists():
        yield
        return
    try:
        from playwright._impl.transport import PipeTransport
    except ModuleNotFoundError:
        # Older Playwright builds used the underscored module name.
        from playwright._impl._transport import PipeTransport
    import functools
    import signal
    import time
    drivers = []
    original = PipeTransport.connect

    def process_identity(pid):
        try:
            fields = pathlib.Path(f'/proc/{pid}/stat').read_text().rsplit(') ', 1)[1].split()
            executable = pathlib.Path(f'/proc/{pid}/exe').resolve()
            if fields[0] in {'Z', 'X'} or int(fields[1]) != os.getpid() or executable.name != 'node':
                return None
            return fields[19]
        except (OSError, ValueError, IndexError):
            return None

    @functools.wraps(original)
    async def connect(transport, *args, **kwargs):
        try:
            return await original(transport, *args, **kwargs)
        finally:
            process = getattr(transport, '_proc', None)
            pid = getattr(process, 'pid', None)
            if isinstance(pid, int) and (identity := process_identity(pid)) is not None:
                drivers.append((transport, pid, identity))
    monkeypatch.setattr(PipeTransport, 'connect', connect)
    yield
    for transport, pid, identity in drivers:
        if process_identity(pid) != identity:
            continue
        try:
            loop = getattr(transport, '_loop', None)
            if loop is not None and loop.is_running():
                loop.call_soon_threadsafe(transport.request_stop)
            else:
                transport.request_stop()
        except (RuntimeError, OSError):
            pass
        deadline = time.monotonic() + 1
        while process_identity(pid) == identity and time.monotonic() < deadline:
            time.sleep(.02)
        if process_identity(pid) == identity:
            os.kill(pid, signal.SIGTERM)
            deadline = time.monotonic() + 2
            while process_identity(pid) == identity and time.monotonic() < deadline:
                time.sleep(.02)
        assert process_identity(pid) != identity, 'Test-owned Playwright driver did not stop'
