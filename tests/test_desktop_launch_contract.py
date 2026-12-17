from __future__ import annotations

import sys
from types import SimpleNamespace


def test_desktop_entrypoint_starts_tray_and_webview(monkeypatch, capsys) -> None:
    from nullion import cli

    tray_ports: list[int] = []
    popen_commands: list[list[str]] = []

    monkeypatch.setattr(cli.sys, "platform", "darwin")
    monkeypatch.setattr(cli, "_install_tray_autostart", lambda *, port, start: tray_ports.append(port) or True)
    monkeypatch.setattr(
        cli.subprocess,
        "Popen",
        lambda command, **kwargs: popen_commands.append(command) or SimpleNamespace(pid=1234),
    )

    cli._open_desktop_entrypoint(port=9123, force_reload=False)

    assert tray_ports == [9123]
    assert popen_commands
    command_head = popen_commands[0][0]
    assert (
        popen_commands[0][:3] == [cli.sys.executable, "-m", "nullion.webview_app"]
        or command_head.endswith("nullion-webview")
    )
    assert "--port" in popen_commands[0]
    assert "9123" in popen_commands[0]
    assert "--browser-fallback" in popen_commands[0]
    assert "Opened Web UI." in capsys.readouterr().out


def test_desktop_entrypoint_falls_back_to_browser_when_webview_launch_fails(monkeypatch, capsys) -> None:
    from nullion import cli

    browser_urls: list[str] = []

    monkeypatch.setattr(cli.sys, "platform", "darwin")
    monkeypatch.setattr(cli, "_install_tray_autostart", lambda *, port, start: True)
    monkeypatch.setattr(cli.subprocess, "Popen", lambda *args, **kwargs: (_ for _ in ()).throw(OSError("blocked")))
    monkeypatch.setattr(
        cli.subprocess,
        "run",
        lambda command, **kwargs: browser_urls.append(command[-1]) or SimpleNamespace(returncode=0),
    )

    cli._open_desktop_entrypoint(port=9124, force_reload=False)

    assert browser_urls == ["http://localhost:9124"]
    assert "Opened Web UI fallback: http://localhost:9124" in capsys.readouterr().out


def test_nullion_dashboard_flag_opens_desktop_entrypoint(monkeypatch) -> None:
    from nullion import cli

    opened: list[tuple[int, bool]] = []

    monkeypatch.setattr(sys, "argv", ["nullion", "--dashboard"])
    monkeypatch.setattr(cli, "_default_web_port", lambda: 9191)
    monkeypatch.setattr(
        cli,
        "_open_desktop_entrypoint",
        lambda *, port, force_reload: opened.append((port, force_reload)),
    )

    cli._nullion_ctl_impl()

    assert opened == [(9191, False)]


def test_forced_window_reload_does_not_reinstall_launch_agent(monkeypatch):
    from nullion import cli
    calls = []
    monkeypatch.setattr(cli, "_start_desktop_tray", lambda **kw: calls.append("tray"))
    monkeypatch.setattr(cli, "_open_native_webview", lambda **kw: calls.append(kw) or True)
    cli._open_desktop_entrypoint(port=8753, force_reload=True)
    assert calls == [{"port": 8753, "force_reload": True}]


def test_stage_env_file_alone_scopes_browser_and_tray(tmp_path, monkeypatch):
    import plistlib
    import pytest
    from nullion import cli, service_control
    from nullion.plugins.browser_plugin.browser_config import nullion_runtime_home

    home = tmp_path / '猫 & <test>' / '.nullion-stage'
    monkeypatch.delenv("NULLION_HOME", raising=False)
    monkeypatch.setenv("NULLION_ENV_FILE", str(home / ".env"))
    monkeypatch.setenv("XPC_SERVICE_NAME", "com.nullion.stage.web")
    monkeypatch.setattr(cli, "_launchd_plist_for_label", lambda label: tmp_path / (label + ".plist"))
    production = tmp_path / "com.nullion.tray.plist"
    production.write_bytes(b"unchanged")
    assert nullion_runtime_home() == cli._active_nullion_home() == service_control._active_nullion_home() == home
    opts = dict(exe=home / "tray", port=8753, env_file=home / ".env", home=home, log_dir=home)
    cli._install_tray_launchd(**opts)
    path = tmp_path / "com.nullion.stage.tray.plist"
    job = plistlib.loads(path.read_bytes())
    assert job["Label"] == "com.nullion.stage.tray"
    assert job["EnvironmentVariables"]["NULLION_HOME"] == str(home)
    assert job["ProgramArguments"][0] == str(home / "tray")
    assert production.read_bytes() == b"unchanged"
    job["WorkingDirectory"] = str(tmp_path / ".nullion")
    path.write_bytes(plistlib.dumps(job))
    with pytest.raises(RuntimeError):
        cli._install_tray_launchd(**opts)
    assert plistlib.loads(path.read_bytes()) == job
    monkeypatch.setattr(service_control, "restart_browser_for_full_restart", lambda: pytest.fail("browser touched"))
    monkeypatch.setenv("NULLION_HOME", str(tmp_path / ".nullion"))
    with pytest.raises(RuntimeError):
        service_control.restart_managed_services()
    monkeypatch.delenv("NULLION_ENV_FILE")
    with pytest.raises(RuntimeError):
        service_control.restart_managed_services()
