from __future__ import annotations

import plistlib
import subprocess
import pytest

from nullion import service_control


def write_job(plist, home=None):
    plist.write_bytes(plistlib.dumps({"Label": plist.stem,
                                      "WorkingDirectory": str(home or service_control._active_nullion_home())}))


def test_launchd_restart_treats_running_agent_as_success_after_kickstart_warning(monkeypatch, tmp_path) -> None:
    plist = tmp_path / "com.nullion.web.plist"
    write_job(plist)
    calls: list[list[str]] = []
    print_calls = 0

    def fake_plist_for_label(label: str):
        assert label == "com.nullion.web"
        return plist

    def fake_run(args: list[str], *, timeout: float = 15.0):  # noqa: ARG001
        nonlocal print_calls
        calls.append(args)
        if args[:2] == ["launchctl", "bootout"]:
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
        if args[:2] == ["launchctl", "bootstrap"]:
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
        if args[:3] == ["launchctl", "kickstart", "-k"]:
            return subprocess.CompletedProcess(args, 5, stdout="", stderr="unknown launchctl error")
        if args[:2] == ["launchctl", "print"]:
            print_calls += 1
            if print_calls == 1:
                return subprocess.CompletedProcess(args, 1, stdout="", stderr="not loaded")
            return subprocess.CompletedProcess(args, 0, stdout="state = running\npid = 4436\n", stderr="")
        if args[:2] == ["ps", "-axo"]:
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
        raise AssertionError(f"unexpected command: {args}")

    monkeypatch.setattr(service_control, "launchd_plist_for_label", fake_plist_for_label)
    monkeypatch.setattr(service_control, "_run", fake_run)
    monkeypatch.setattr(service_control.os, "getuid", lambda: 501)

    message = service_control.restart_managed_service("web", manager="launchd")

    assert message == "Restarted the Web service (com.nullion.web)."
    assert ["launchctl", "print", "gui/501/com.nullion.web"] in calls
    assert ["launchctl", "bootout", "gui/501/com.nullion.web"] in calls


def test_launchd_restart_retries_bootstrap_for_unloaded_agent(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(service_control, "service_enabled", lambda _: True)
    plist = tmp_path / "ai.nullion.telegram.plist"
    write_job(plist)
    calls: list[list[str]] = []
    bootstrap_calls = 0

    def fake_plist_for_label(label: str):
        assert label == "ai.nullion.telegram"
        return plist

    def fake_run(args: list[str], *, timeout: float = 15.0):  # noqa: ARG001
        nonlocal bootstrap_calls
        calls.append(args)
        if args[:2] == ["launchctl", "bootout"]:
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
        if args[:2] == ["launchctl", "bootstrap"]:
            bootstrap_calls += 1
            if bootstrap_calls == 1:
                return subprocess.CompletedProcess(args, 5, stdout="", stderr="Bootstrap failed")
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
        if args[:3] == ["launchctl", "kickstart", "-k"]:
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
        if args[:2] == ["launchctl", "print"]:
            if bootstrap_calls < 2:
                return subprocess.CompletedProcess(args, 1, stdout="", stderr="not loaded")
            return subprocess.CompletedProcess(args, 0, stdout="state = running\npid = 4436\n", stderr="")
        if args[:2] == ["ps", "-axo"]:
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
        raise AssertionError(f"unexpected command: {args}")

    monkeypatch.setattr(service_control, "launchd_plist_for_label", fake_plist_for_label)
    monkeypatch.setattr(service_control, "_run", fake_run)
    monkeypatch.setattr(service_control.os, "getuid", lambda: 501)

    message = service_control.restart_managed_service("telegram", manager="launchd")

    assert message == "Restarted the Telegram service (ai.nullion.telegram)."
    assert bootstrap_calls == 2


def test_launchd_restart_kills_stale_tray_and_webview_processes(monkeypatch, tmp_path) -> None:
    plist = tmp_path / "com.nullion.tray.plist"
    home = tmp_path / "home"
    write_job(plist, home)
    tray = home / "venv" / "bin" / "nullion-tray"
    python = home / "venv" / "bin" / "python"
    calls: list[list[str]] = []
    killed: list[list[str]] = []
    ps_remaining = True
    loaded = False

    def fake_run(args: list[str], *, timeout: float = 15.0):  # noqa: ARG001
        nonlocal loaded, ps_remaining
        calls.append(args)
        if args[:2] == ["launchctl", "bootout"]:
            loaded = False
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
        if args[:2] == ["launchctl", "bootstrap"]:
            loaded = True
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
        if args[:3] == ["launchctl", "kickstart", "-k"]:
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
        if args[:2] == ["launchctl", "print"]:
            if not loaded:
                return subprocess.CompletedProcess(args, 1, stdout="", stderr="not loaded")
            return subprocess.CompletedProcess(args, 0, stdout="state = running\npid = 999\n", stderr="")
        if args[:2] == ["ps", "-axo"]:
            stdout = ""
            if ps_remaining:  # Numbers above any real one, or the test could name its own process.
                stdout = (
                    f"9000111 {tray} --port 8742\n"
                    f"9000112 {python} -m nullion.webview_app --port 8742\n"
                )
            return subprocess.CompletedProcess(args, 0, stdout=stdout, stderr="")
        if args[:1] == ["kill"]:
            killed.append(args)
            ps_remaining = False
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
        raise AssertionError(f"unexpected command: {args}")

    monkeypatch.setenv("NULLION_HOME", str(home))
    monkeypatch.setenv("NULLION_ENV_FILE", str(home / ".env"))
    monkeypatch.setattr(service_control, "launchd_plist_for_label", lambda label: plist)
    monkeypatch.setattr(service_control, "_run", fake_run)
    monkeypatch.setattr(service_control.os, "getuid", lambda: 501)

    message = service_control.restart_managed_service("tray", manager="launchd")

    assert message == "Restarted the Tray service (com.nullion.tray)."
    assert ["kill", "-TERM", "9000111"] in killed
    assert ["kill", "-TERM", "9000112"] in killed


@pytest.mark.parametrize('service,label', [('telegram', 'ai.nullion.telegram'), ('web', 'com.nullion.web'),
                                         ('slack', 'ai.nullion.slack'), ('discord', 'ai.nullion.discord')])
def test_self_restart_never_unloads_its_own_launchd_job(monkeypatch, tmp_path, service, label):
    monkeypatch.setattr(service_control, "service_enabled", lambda _: True)
    plist = tmp_path/(label+'.plist'); write_job(plist)
    monkeypatch.setenv('XPC_SERVICE_NAME', label)
    monkeypatch.delenv('NULLION_ENV_FILE', raising=False)
    monkeypatch.setattr(service_control, 'launchd_plist_for_label', lambda _: plist)
    calls = []
    def run(args, **kwargs):
        calls.append(args)
        return subprocess.CompletedProcess(args, 0, stdout='', stderr='')
    monkeypatch.setattr(service_control, '_run', run)
    message = service_control.restart_managed_service(service, manager='launchd')
    assert 'Restarted' in message
    assert len(calls) == 1 and calls[0][:3] == ['launchctl', 'kickstart', '-k']
def test_full_restart_prepares_browser_once_and_chat_only_does_not(monkeypatch):
    calls = []
    monkeypatch.setattr(service_control, "restart_browser_for_full_restart",
                        lambda: calls.append("browser"))
    monkeypatch.setattr(service_control, "restart_managed_service",
                        lambda name, **kwargs: calls.append(name) or "restarted")

    monkeypatch.setenv("NULLION_TELEGRAM_BOT_TOKEN", "test")
    monkeypatch.setenv("NULLION_TELEGRAM_OPERATOR_CHAT_ID", "1234")
    monkeypatch.setenv("NULLION_SLACK_ENABLED", "false")
    monkeypatch.setenv("NULLION_DISCORD_ENABLED", "false")
    service_control.restart_managed_services()
    assert calls == ["browser", *service_control.service_names(groups={"core", "support"}), "telegram"]

    calls.clear()
    service_control.restart_managed_services(groups={"chat"})
    assert calls == ["telegram"]


@pytest.mark.parametrize('namespace', ['stage', 'test'])
def test_restart_ignores_production_even_when_local_job_missing(tmp_path, monkeypatch, namespace):
    monkeypatch.setattr(service_control, "service_enabled", lambda _: True)
    monkeypatch.setenv('NULLION_HOME', str(tmp_path / ('.nullion-' + namespace)))
    monkeypatch.delenv('NULLION_ENV_FILE', raising=False)
    monkeypatch.setattr(service_control, 'launchd_plist_for_label', lambda label: tmp_path / (label + '.plist'))
    monkeypatch.setattr(service_control, '_run', lambda *a, **kw: pytest.fail('unexpected process operation'))
    for service in service_control.MANAGED_SERVICES:
        for prefix in service.launchd_prefixes:
            write_job(tmp_path / f'{prefix}.nullion.{service.name}.plist', tmp_path / '.nullion')
        with pytest.raises(FileNotFoundError):
            service_control.restart_managed_service(service.name, manager='launchd')
        for label in service.launchd_labels:
            assert f'.nullion.{namespace}.' in label
            write_job(tmp_path / (label + '.plist'), tmp_path / '.nullion')
        with pytest.raises(RuntimeError, match='belongs'):
            service_control.restart_managed_service(service.name, manager='launchd')


def test_recovery_and_web_share_disabled_service_and_unloaded_status(monkeypatch, tmp_path):
    from nullion import recovery, web_app
    monkeypatch.setenv("NULLION_SLACK_ENABLED", "false")
    monkeypatch.setenv("NULLION_DISCORD_ENABLED", "false")
    monkeypatch.setenv("NULLION_TELEGRAM_BOT_TOKEN", "test")
    monkeypatch.setenv("NULLION_TELEGRAM_OPERATOR_CHAT_ID", "42")
    monkeypatch.setattr(service_control, "launchd_available", lambda: True)
    monkeypatch.setattr(service_control, "launchd_plist_for_label", lambda label: tmp_path / (label + ".plist"))
    for service in service_control.MANAGED_SERVICES:
        write_job(tmp_path / (service.launchd_labels[0] + ".plist"))
    monkeypatch.setattr(service_control, "_launchd_print", lambda label: subprocess.CompletedProcess(
        [], 0, stdout="state = waiting\nruns = 4\n"))
    statuses = {row["name"]: row for row in web_app._chat_services_status_payload()}
    assert statuses["telegram"]["state"] == "attention"
    assert not statuses["discord"]["restartable"]
    monkeypatch.setattr(recovery, "begin_gateway_restart_notice", lambda: None)
    monkeypatch.setattr(service_control, "restart_browser_for_full_restart", lambda: None)
    monkeypatch.setattr(service_control, "restart_managed_service", lambda name, **kw: name)
    assert [r["service"] for r in recovery.restart_services(["all"])] == [
        *service_control.service_names(groups={"core", "support"}), "telegram"]
    outcomes = [service_control.ServiceRestartResult("web", True, "ok"),
                service_control.ServiceRestartResult("telegram", False, "offline")]
    assert "telegram — offline" in service_control.successful_restart_message(outcomes)


def test_launchctl_nested_coalition_does_not_override_running_service():
    result = subprocess.CompletedProcess([], 0, stdout="\tstate = running\n\tpid = 271\n\t\tstate = active\n")
    assert service_control.launchd_job_running(result)

def test_direct_restart_rejects_disabled_service_before_accessing_manager(monkeypatch):
    monkeypatch.delenv('NULLION_TELEGRAM_BOT_TOKEN', raising=False)
    monkeypatch.setattr(service_control, '_run', lambda *a, **kw: pytest.fail('unexpected process operation'))
    with pytest.raises(RuntimeError, match='disabled or incomplete'):
        service_control.restart_managed_service('telegram', manager='launchd')


def test_stale_worker_cleanup_only_escalates_surviving_original_processes(monkeypatch):
    snapshots = iter(([101, 102], [102, 103], [102, 103]))
    calls = []
    monkeypatch.setattr(service_control, "_stale_launchd_process_pids", lambda _: next(snapshots))
    monkeypatch.setattr(service_control, "_run", lambda cmd, **kw: calls.append(cmd))
    monkeypatch.setattr(service_control, "wait_for_readiness", lambda check, **kw: check())
    service_control._terminate_stale_launchd_processes(object())
    assert calls == [["kill", "-TERM", "101"], ["kill", "-TERM", "102"], ["kill", "-KILL", "102"]]
