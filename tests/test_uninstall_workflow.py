from __future__ import annotations

import errno
import os
import shutil
from types import SimpleNamespace

import pytest

from nullion import cli


def test_remove_path_retries_directory_not_empty_race(monkeypatch, tmp_path) -> None:
    target = tmp_path / "nullion-home"
    target.mkdir()
    (target / "late.log").write_text("still flushing", encoding="utf-8")
    real_rmtree = shutil.rmtree
    calls = {"count": 0}

    def flaky_rmtree(path, *args, **kwargs):
        if path == target and calls["count"] == 0:
            calls["count"] += 1
            raise OSError(errno.ENOTEMPTY, "Directory not empty", str(path))
        return real_rmtree(path, *args, **kwargs)

    monkeypatch.setattr(cli.shutil, "rmtree", flaky_rmtree)
    monkeypatch.setattr(cli.time, "sleep", lambda _seconds: None)

    message = cli._remove_path(target, dry_run=False)

    assert message == f"Removed {target}"
    assert not target.exists()
    assert calls["count"] == 1


def test_remove_path_keeps_dry_run_directory(tmp_path) -> None:
    target = tmp_path / "nullion-home"
    target.mkdir()
    (target / "runtime-store.json").write_text("{}", encoding="utf-8")

    message = cli._remove_path(target, dry_run=True)

    assert message == f"Would remove {target}"
    assert target.exists()
    assert (target / "runtime-store.json").exists()


def test_remove_path_schedules_windows_retry_for_locked_tree(monkeypatch, tmp_path) -> None:
    target = tmp_path / "nullion-home"
    target.mkdir()
    (target / "locked.pyd").write_text("locked", encoding="utf-8")
    scheduled: list[object] = []

    def locked_rmtree(_path, *args, **kwargs):
        raise PermissionError(errno.EACCES, "Access is denied", str(target / "locked.pyd"))

    monkeypatch.setattr(cli, "os", SimpleNamespace(name="nt", getpid=os.getpid))
    monkeypatch.setattr(cli.shutil, "rmtree", locked_rmtree)
    monkeypatch.setattr(cli, "_schedule_windows_tree_removal", lambda path: scheduled.append(path))

    message = cli._remove_path(target, dry_run=False)

    assert message == f"Scheduled removal of {target}"
    assert scheduled == [target]


def test_kill_existing_webview_uses_taskkill_on_windows(monkeypatch, tmp_path) -> None:
    home = tmp_path / ".nullion"
    home.mkdir()
    pid_file = home / "webview.pid"
    pid_file.write_text("12345", encoding="utf-8")
    calls: list[list[str]] = []

    def fake_run(args, **kwargs):
        calls.append(list(args))
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(cli, "_NULLION_HOME", home)
    monkeypatch.setattr(cli, "os", SimpleNamespace(name="nt", environ=os.environ, getpid=os.getpid))
    monkeypatch.setattr(cli.subprocess, "run", fake_run)

    cli._kill_existing_webview(pid_file=pid_file)

    assert calls == [["taskkill", "/PID", "12345", "/T", "/F"]]
    assert not pid_file.exists()


def test_remove_launchd_services_does_not_bootout_unowned_labels(monkeypatch, tmp_path) -> None:
    launch_agents = tmp_path / "Library" / "LaunchAgents"
    calls: list[list[str]] = []

    monkeypatch.setattr(
        cli,
        "_launchd_plist_for_label",
        lambda label: launch_agents / f"{label}.plist",
    )
    monkeypatch.setattr(cli.shutil, "which", lambda command: f"/bin/{command}")
    monkeypatch.setattr(
        cli,
        "_run_uninstall_subprocess",
        lambda command, *, dry_run: calls.append(list(command)),
    )

    actions = cli._remove_launchd_services(dry_run=False)

    assert actions == []
    assert calls == []


def test_remove_launchd_services_only_boots_out_owned_labels(monkeypatch, tmp_path) -> None:
    launch_agents = tmp_path / "Library" / "LaunchAgents"
    launch_agents.mkdir(parents=True)
    tray_plist = launch_agents / "com.nullion.tray.plist"
    tray_plist.write_text("plist", encoding="utf-8")
    calls: list[list[str]] = []

    monkeypatch.setattr(
        cli,
        "_launchd_plist_for_label",
        lambda label: launch_agents / f"{label}.plist",
    )
    monkeypatch.setattr(cli.shutil, "which", lambda command: f"/bin/{command}")
    monkeypatch.setattr(cli.os, "getuid", lambda: 501)
    monkeypatch.setattr(cli, "_ask_service_manager", lambda command: f"{command[2]} = {{\n\tpath = {tray_plist}\n}}")
    monkeypatch.setattr(
        cli,
        "_run_uninstall_subprocess",
        lambda command, *, dry_run: calls.append(list(command)),
    )

    actions = cli._remove_launchd_services(dry_run=False)

    assert calls == [
        ["launchctl", "bootout", "gui/501/com.nullion.tray"],
        ["launchctl", "unload", str(tray_plist)],
    ]
    assert actions == [f"Removed {tray_plist}"]
    assert not tray_plist.exists()


@pytest.mark.parametrize("dry_run", [True, False])
@pytest.mark.parametrize("name", ["NULLION_HOME", "NULLION_ENV_FILE"])
def test_uninstall_refuses_the_settings_of_another_installation(monkeypatch, tmp_path, capsys, name, dry_run) -> None:
    home, trial = tmp_path / "user" / ".nullion", tmp_path / "trial" / ".nullion"
    home.mkdir(parents=True)
    for other in ("NULLION_HOME", "NULLION_ENV_FILE", "XPC_SERVICE_NAME"):
        monkeypatch.delenv(other, raising=False)
    monkeypatch.setenv(name, str(trial if name == "NULLION_HOME" else trial / ".env"))
    monkeypatch.setattr(cli, "_NULLION_HOME", home)
    monkeypatch.setattr(cli, "_remove_launchd_services", lambda **_options: pytest.fail("something was removed"))

    with pytest.raises(SystemExit, match="Nothing was removed"):
        cli._run_uninstall_cli(yes=True, dry_run=dry_run)

    assert home.exists()
    assert "This will remove" not in capsys.readouterr().out


def test_uninstall_leaves_the_python_of_another_installation(monkeypatch, tmp_path) -> None:
    home, other = tmp_path / "user" / ".nullion", tmp_path / "other" / ".nullion"
    other.mkdir(parents=True)
    (other / ".env").touch()
    ran: list[list[str]] = []
    monkeypatch.setattr(cli, "_NULLION_HOME", home)
    monkeypatch.setattr(cli, "_run_uninstall_subprocess", lambda command, **_options: ran.append(command))

    monkeypatch.setattr(cli.sys, "prefix", str(other / "venv"))
    assert str(other) in cli._uninstall_python_package(dry_run=False, keep_data=True)[0]
    assert not ran

    monkeypatch.setattr(cli.sys, "prefix", str(home / "venv"))
    cli._uninstall_python_package(dry_run=False, keep_data=True)
    assert len(ran) == 1


def _same_named_services(monkeypatch, tmp_path, *, own: bool) -> tuple[list[list[str]], list[object]]:
    """Files of a trial, and a service manager that runs those files or the ones of the real installation."""
    trial, real = tmp_path / "trial", tmp_path / "real"
    home = trial / ".nullion"
    files = [trial / "com.nullion.web.plist", trial / "nullion.service"]
    home.mkdir(parents=True)
    for path in files:
        path.write_text("service", encoding="utf-8")
    owner = trial if own else real
    ran: list[list[str]] = []

    def answer(command: list[str]) -> str:
        if command[0] == "launchctl" and command[2].endswith("/com.nullion.web"):
            return f"{command[2]} = {{\n\tpath = {owner / 'com.nullion.web.plist'}\n\tstate = running\n}}"
        if command[0] == "systemctl" and command[-1] == "nullion.service":
            return f"{owner / 'nullion.service'}\n"
        if command[:4] == ["schtasks", "/Query", "/FO", "CSV"]:
            return '"\\Nullion Tray","N/A","Ready"\n'
        if command[0] == "schtasks" and "Nullion Tray" in command:
            return f'<Command>"{owner / ".nullion" / "start-nullion-tray.bat"}"</Command>'
        return ""

    monkeypatch.setattr(cli, "_NULLION_HOME", home)
    monkeypatch.setattr(cli, "_launchd_plist_for_label", lambda label: trial / f"{label}.plist")
    monkeypatch.setattr(cli, "_systemd_service_for_name", lambda name: trial / name)
    monkeypatch.setattr(cli.shutil, "which", lambda command: f"/bin/{command}")
    monkeypatch.setattr(cli.os, "getuid", lambda: 501, raising=False)
    monkeypatch.setattr(cli, "_ask_service_manager", answer)
    monkeypatch.setattr(cli, "_run_uninstall_subprocess", lambda command, *, dry_run: ran.append(list(command)))
    return ran, files


def test_uninstall_leaves_running_services_of_another_installation(monkeypatch, tmp_path) -> None:
    ran, files = _same_named_services(monkeypatch, tmp_path, own=False)

    said = [
        *cli._remove_launchd_services(dry_run=False),
        *cli._remove_systemd_services(dry_run=False),
        *cli._remove_windows_tasks(dry_run=False),
    ]

    assert ran == [["systemctl", "--user", "daemon-reload"]]
    assert [line for line in said if line.startswith("Left ")] == [
        f"Left com.nullion.web running; it was not started from {files[0]}",
        f"Left Windows scheduled task Nullion Tray; it does not start a program in {tmp_path / 'trial' / '.nullion'}",
    ]
    assert not any(path.exists() for path in files)  # The trial's own files still go.


def test_uninstall_stops_its_own_services(monkeypatch, tmp_path) -> None:
    ran, files = _same_named_services(monkeypatch, tmp_path, own=True)

    cli._remove_launchd_services(dry_run=False)
    cli._remove_systemd_services(dry_run=False)
    cli._remove_windows_tasks(dry_run=False)

    assert ran == [
        ["launchctl", "bootout", "gui/501/com.nullion.web"],
        ["launchctl", "unload", str(files[0])],
        ["systemctl", "--user", "disable", "--now", "nullion.service"],
        ["systemctl", "--user", "daemon-reload"],
        ["schtasks", "/Delete", "/TN", "Nullion Tray", "/F"],
    ]
    assert not any(path.exists() for path in files)


@pytest.mark.parametrize(
    ("tasks", "unchecked"),
    [('"\\Nullion Tray","N/A","Ready"\n', ["Nullion Tray"]), ('"\\Other","N/A","Ready"\n', []), ("", list(cli._WINDOWS_TASKS))],
)
def test_uninstall_names_the_scheduled_tasks_it_could_not_check(monkeypatch, tasks, unchecked) -> None:
    monkeypatch.setattr(cli.shutil, "which", lambda command: f"/bin/{command}")
    monkeypatch.setattr(cli, "_ask_service_manager", lambda command: "" if "/XML" in command else tasks)
    monkeypatch.setattr(cli, "_run_uninstall_subprocess", lambda *_args, **_options: pytest.fail("deleted unchecked"))

    said = cli._remove_windows_tasks(dry_run=False)

    assert len(said) == len(unchecked)
    assert all(f"scheduled task {task}." in line for task, line in zip(unchecked, said, strict=True))
