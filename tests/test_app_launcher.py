from __future__ import annotations

import os
from pathlib import Path
import plistlib
import subprocess
import sys
import threading
from types import SimpleNamespace

import pytest

from tests.test_native_window import fake_window
from nullion import app_launcher, cli, desktop_entrypoint, service_control, tray_app, updater, webview_app


@pytest.fixture
def home(monkeypatch, tmp_path):
    user = tmp_path / "it's $HOME & co"
    home = user / ".nullion"
    (home / "logs").mkdir(parents=True)
    monkeypatch.setenv("HOME", str(user))
    monkeypatch.setenv("NULLION_APPLICATIONS_DIR", str(user / "Applications"))
    for name in ("NULLION_HOME", "NULLION_ENV_FILE", "XDG_DATA_HOME", "XPC_SERVICE_NAME"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(app_launcher.sys, "platform", "darwin")
    return home


def _fake_python(home: Path) -> Path:
    """Stands in for the installation's Python and notes how it was called."""
    python = home / "venv" / "bin" / "python"
    python.parent.mkdir(parents=True)
    python.write_text('#!/bin/sh\nprintf "%s\\n" "$NULLION_HOME" "$NULLION_ENV_FILE" "$CFProcessPath" "$PWD" "$@" '
                      '> "$NULLION_HOME/called"\n')
    python.chmod(0o755)
    return home / "called"


def test_mac_app_runs_the_window_of_its_installation(home):
    called = _fake_python(home)
    app = app_launcher.install(home)
    assert app == home.parent / "Applications" / "Nullion.app" == app_launcher.mac_app(home)
    info = plistlib.loads((app / "Contents/Info.plist").read_bytes())
    program = app / "Contents/MacOS" / info["CFBundleExecutable"]
    assert (app / "Contents/Resources/Nullion.icns").read_bytes()[:4] == b"icns"
    subprocess.run([str(program), "--port", "9123"], check=True)
    assert called.read_text().splitlines() == [
        str(home), str(home / ".env"), str(program), str(home),
        "-m", "nullion.webview_app", "--browser-fallback", "--port", "9123"]
    assert not list(app.rglob("*.new"))


def test_mac_app_is_written_again_only_when_it_differs(home):
    app = app_launcher.install(home)
    before = {path: path.stat().st_ino for path in app.rglob("*") if path.is_file()}
    assert app_launcher.install(home) == app
    assert before == {path: path.stat().st_ino for path in app.rglob("*") if path.is_file()}
    (app / "Contents/Resources/Nullion.icns").write_bytes(b"old icon")
    app_launcher.install(home)
    assert (app / "Contents/Resources/Nullion.icns").read_bytes() != b"old icon"


def test_other_apps_and_other_installations_are_left_alone(home, monkeypatch):
    app = home.parent / "Applications" / "Nullion.app"
    (app / "Contents").mkdir(parents=True)
    foreign = plistlib.dumps({"CFBundleIdentifier": "com.example.other"})
    (app / "Contents/Info.plist").write_bytes(foreign)
    assert app_launcher.install(home) is None and app_launcher.installed(home) is None
    assert (app / "Contents/Info.plist").read_bytes() == foreign
    assert app_launcher.install(home.with_name(".nullion-stage")) is None
    own = home.parent / "own"
    monkeypatch.setattr(app_launcher, "_application_folders", lambda: [app.parent, own])
    assert app_launcher.install(home) == own / "Nullion.app"


def test_a_folder_without_write_access_leaves_nothing_behind(home, monkeypatch):
    if os.geteuid() == 0:
        pytest.skip("root can write everywhere")
    locked, own = home.parent / "locked", home.parent / "own"
    locked.mkdir(mode=0o555)
    monkeypatch.setattr(app_launcher, "_application_folders", lambda: [locked, own])
    assert app_launcher.install(home) == own / "Nullion.app"
    assert not list(locked.iterdir())


def test_linux_entry(home, monkeypatch):
    monkeypatch.setattr(app_launcher.sys, "platform", "linux")
    entry = app_launcher.install(home)
    assert entry == home.parent / ".local/share/applications/nullion.desktop" == app_launcher.installed(home)
    lines = dict(line.split("=", 1) for line in entry.read_text().splitlines() if "=" in line)
    assert '"-m" "nullion.webview_app" "--browser-fallback" "--env-file"' in lines["Exec"]
    assert "it's \\\\$HOME & co" in lines["Exec"]
    assert Path(lines["Icon"]).exists()


def test_windows_shortcut(home, monkeypatch):
    calls = []
    monkeypatch.setenv("APPDATA", str(home.parent / "AppData"))
    monkeypatch.setattr(app_launcher.subprocess, "run",
                        lambda command, **options: calls.append((command, options)) or SimpleNamespace(returncode=0))
    link = app_launcher._install_windows_shortcut(home, "robot.ico")
    assert link.name == "Nullion.lnk" and link.parent.name == "Programs" and link.parent.is_dir()
    environment = calls[0][1]["env"]
    assert environment["NULLION_LINK"] == str(link)
    assert environment["NULLION_LINK_TARGET"].endswith("pythonw.exe")
    assert "-m nullion.webview_app --browser-fallback --env-file" in environment["NULLION_LINK_ARGUMENTS"]
    monkeypatch.setattr(app_launcher.subprocess, "run",
                        lambda *_a, **_k: SimpleNamespace(returncode=1, stderr="blocked", stdout=""))
    assert app_launcher._install_windows_shortcut(home, "robot.ico") is None


@pytest.mark.parametrize("main", [True, False])
def test_every_install_and_update_makes_the_icon(home, tmp_path, monkeypatch, main):
    monkeypatch.setenv(updater._UPDATE_RESTARTS_ENV, "1")
    target = home if main else tmp_path / "other"
    target.mkdir(exist_ok=True)
    details = updater.run_post_update_migrations(checkpoint_path=target / "runtime.db", install_dir=target)
    app = home.parent / "Applications" / "Nullion.app"
    assert (details.get("app_icon"), app.exists()) == ((str(app), True) if main else (None, False))


@pytest.mark.parametrize("dry_run", [True, False])
def test_uninstall_removes_the_icon(home, monkeypatch, dry_run, capsys):
    app = app_launcher.install(home)
    shared, own, cache = (home.parent / "Library" / name for name in
                          ("WebKit/python3", "WebKit/ai.nullion.desktop", "Caches/ai.nullion.desktop"))
    for folder in (shared, own, cache):
        folder.mkdir(parents=True)
    monkeypatch.setattr(cli, "_NULLION_HOME", home)
    for name in ("_remove_launchd_services", "_remove_systemd_services", "_remove_windows_tasks", "_uninstall_python_package"):
        monkeypatch.setattr(cli, name, lambda **_options: [])
    cli._run_uninstall_cli(yes=True, dry_run=dry_run)
    assert app.exists() is dry_run and home.exists() is dry_run
    assert own.exists() is dry_run and cache.exists() is dry_run
    assert shared.exists(), "other programs keep their data there"
    assert str(app) in capsys.readouterr().out


def test_uninstall_goes_on_when_the_icon_cannot_be_removed(home, monkeypatch, capsys):
    if os.geteuid() == 0:
        pytest.skip("root can delete everywhere")
    app = app_launcher.install(home)
    monkeypatch.setattr(cli, "_NULLION_HOME", home)
    for name in ("_remove_launchd_services", "_remove_systemd_services", "_remove_windows_tasks", "_uninstall_python_package"):
        monkeypatch.setattr(cli, name, lambda **_options: [])
    app.parent.chmod(0o555)
    try:
        cli._run_uninstall_cli(yes=True)
    finally:
        app.parent.chmod(0o755)
    said = [line for line in capsys.readouterr().out.splitlines() if "Could not remove the Nullion icon" in line]
    assert len(said) == 1 and str(app) in said[0]
    assert not home.exists()


def test_tray_and_command_line_open_the_window_through_the_app(home, monkeypatch):
    app = app_launcher.install(home)
    opened, started = [], []
    monkeypatch.setattr(desktop_entrypoint.subprocess, "run",
                        lambda command, **_options: opened.append(command) or SimpleNamespace(returncode=0))
    monkeypatch.setattr(desktop_entrypoint.subprocess, "Popen", lambda command, **_options: started.append(command))
    monkeypatch.setenv("NULLION_ENV_FILE", str(home / ".env"))
    assert cli._open_native_webview(port=9123)
    tray_app.NullionTray(host="127.0.0.1", port=9123, poll_interval=10).open_approvals()
    assert [command[:3] for command in opened] == [["open", str(app), "--args"]] * 2
    # The path counts only if no window is open yet. An open one just comes to the front.
    assert opened[1][-2:] == ["--path", "#approvals"] and not started
    monkeypatch.setattr(cli, "_kill_existing_webview", lambda: None)
    assert cli._open_native_webview(port=9123, force_reload=True)
    assert opened.pop()[:3] == ["open", "-n", str(app)]
    monkeypatch.setenv("NULLION_ENV_FILE", str(home.with_name(".nullion-stage") / ".env"))
    assert cli._open_native_webview(port=8753)
    assert started[0][:3] == [sys.executable, "-m", "nullion.webview_app"] and len(opened) == 2


def test_second_window_brings_the_open_one_to_the_front(home, monkeypatch):
    from nullion.entrypoint_guard import SingleInstanceLock

    monkeypatch.setenv("NULLION_HOME", str(home))
    (home / "webview.pid").write_text(f"{os.getpid()}\n")
    focused = []
    monkeypatch.setitem(sys.modules, "webview", SimpleNamespace())
    monkeypatch.setattr(webview_app, "_focus_process", lambda pid: focused.append(pid) or True)
    monkeypatch.setattr(webview_app, "_run_webview", lambda *_a: pytest.fail("a second window"))
    monkeypatch.setattr(sys, "argv", ["nullion-webview"])
    lock = SingleInstanceLock("webview")
    assert lock.acquire()
    try:
        webview_app._cli_impl()
    finally:
        lock.release()
    assert focused == [os.getpid()]


def test_window_starts_nullion_once_when_it_stays_unreachable(monkeypatch):
    calls, started = [], threading.Event()
    answers = {"ok": False, "status": 0, "message": "refused"}
    monkeypatch.setattr(webview_app, "_check_loading_screen_health", lambda _url: dict(answers))
    monkeypatch.setattr(service_control, "start_stopped_services",
                        lambda *, port: calls.append(port) or started.set() or True)
    api = webview_app._LoadingScreenApi("http://127.0.0.1:8753/#approvals")
    api.health(), api.health()
    assert not calls
    answers["status"] = 503  # It runs, but isn't ready.
    api.health()
    answers["status"] = 0
    for _ in range(3):
        assert not calls
        api.health()
    assert started.wait(5)
    for _ in range(6):
        api.health()
    assert calls == [8753]


def test_window_without_a_web_view_starts_nullion_and_opens_the_browser(monkeypatch):
    class WebViewException(Exception):
        pass

    def start(**_options):
        raise WebViewException("no GTK")

    healthy, opened = [], []
    monkeypatch.setattr(webview_app, "_write_window_pid", lambda: None)
    monkeypatch.setattr(webview_app, "_webview_icon_path", lambda: "")
    monkeypatch.setattr(webview_app, "_set_macos_app_icon", lambda _path: None)
    monkeypatch.setattr(webview_app, "_check_loading_screen_health", lambda _url: {"ok": bool(healthy), "status": 0})
    monkeypatch.setattr(service_control, "start_stopped_services", lambda *, port: healthy.append(port) or True)
    monkeypatch.setattr(webview_app.webbrowser, "open", opened.append)
    window = SimpleNamespace(create_window=lambda *_a, **_k: fake_window(), start=start, WebViewException=WebViewException)
    options = SimpleNamespace(width=800, height=600, debug=False, browser_fallback=True)
    webview_app._run_webview(options, window, "http://127.0.0.1:8742")
    assert healthy == [8742] and opened == ["http://127.0.0.1:8742"]
    options.browser_fallback = False
    with pytest.raises(WebViewException):
        webview_app._run_webview(options, window, "http://127.0.0.1:8742")


@pytest.fixture
def services(home, monkeypatch):
    state = SimpleNamespace(running={}, managed={"web", "tray", "telegram"}, update=True, restarted=[], windows=False)
    monkeypatch.setenv("NULLION_HOME", str(home))
    monkeypatch.setattr(updater, "update_lock_is_free", lambda: state.update)
    monkeypatch.setattr(service_control, "running_pid", state.running.get)
    monkeypatch.setattr(service_control, "restarts_by_manager", lambda name: name in state.managed)
    monkeypatch.setattr(service_control, "windows_tasks_available", lambda: state.windows)
    monkeypatch.setattr(service_control, "restart_managed_services", lambda names: state.restarted.append(names)
                        or [service_control.ServiceRestartResult(name, True, "") for name in names])
    return state


def test_only_stopped_services_start(services):
    services.running["telegram"] = 5  # It may be in the middle of a job.
    assert service_control.start_stopped_services(port=8742)
    assert services.restarted == [["web", "tray"]]


@pytest.mark.parametrize("fact", ["web runs", "update"])
def test_nothing_starts_while_nullion_comes_up_or_updates(services, fact):
    if fact == "update":
        services.update = False
    else:
        services.running["web"] = 7
    assert not service_control.start_stopped_services(port=8742)
    assert not services.restarted


def test_nothing_starts_while_an_installer_replaces_the_files(services, home):
    marker = home / "installing"
    marker.touch()
    assert not service_control.start_stopped_services(port=8742)
    assert not services.restarted
    two_hours_ago = marker.stat().st_mtime - 7200
    os.utime(marker, (two_hours_ago, two_hours_ago))  # The installer broke off.
    assert service_control.start_stopped_services(port=8742)


def test_without_auto_start_the_web_app_starts_directly(services, home, monkeypatch):
    started = []
    services.managed.clear()
    monkeypatch.setattr(service_control.subprocess, "Popen", lambda command, **options: started.append((command, options)))
    assert service_control.start_stopped_services(port=9123)
    command, options = started[0]
    assert command[1:5] == ["-m", "nullion.web_app", "--port", "9123"] and str(home / "runtime.db") in command
    assert options["start_new_session"] and not services.restarted


def test_windows_never_ends_a_running_task(services, monkeypatch):
    services.windows, commands = True, []

    def run(command, **_options):
        commands.append(command)
        wrapper = service_control._active_nullion_home().resolve() / "start-nullion.bat"
        found = command[1] != "/Query" or command[3] == "Nullion Web Dashboard"
        return SimpleNamespace(returncode=0 if found else 1,
                               stdout=f"<Task><Actions><Exec><Command>{str(wrapper).replace('&', '&amp;')}</Command></Exec></Actions></Task>")

    monkeypatch.setattr(service_control, "_run", run)
    assert service_control.start_stopped_services(port=8742)
    assert ["schtasks", "/Run", "/TN", "Nullion Web Dashboard"] in commands
    assert not [command for command in commands if "/End" in command]


@pytest.mark.parametrize(("installer", "mark", "unmark", "changes"), [
    ("install.sh", 'touch "$NULLION_INSTALL_DIR/installing"', 'rm -f "$NULLION_INSTALL_DIR/installing"',
     ['checkout_latest_release "$SOURCE_DIR"', "pip install --quiet --no-cache-dir -e",
      "finalize_runtime_database"]),
    ("install.ps1", 'New-Item -ItemType File -Path (Join-Path $NULLION_DIR "installing")',
     'Remove-Item -Force (Join-Path $NULLION_DIR "installing")',
     ["Checkout-InstallTarget $SOURCE_DIR", "-m pip install --quiet --no-cache-dir -e",
      "Invoke-NullionRuntimeFinalization"]),
])
def test_the_installers_mark_every_step_that_a_start_would_disturb(installer, mark, unmark, changes):
    lines = [line.strip() for line in (Path(__file__).parents[1] / installer).read_text(encoding="utf-8").splitlines()]
    marked, found = False, set()
    for line in lines:
        marked = not line.startswith(unmark) and (marked or line.startswith(mark))
        # Definitions of these functions come earlier in the file and end with a bracket.
        found |= {(step, marked) for step in changes if step in line and not line.endswith("{")}
    assert found == {(step, True) for step in changes}
