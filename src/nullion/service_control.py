"""Service manager helpers for restarting installed Nullion services."""
from __future__ import annotations

import os
import plistlib
import shutil
import subprocess
import sys
import time
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Literal, TypedDict

from langgraph.graph import END, START, StateGraph
from tenacity import Retrying, retry_if_result, stop_after_attempt, stop_before_delay, wait_fixed


from nullion.runtime_home import check_installation, launchd_namespace, nullion_runtime_home as _active_nullion_home


ServiceGroup = Literal["core", "chat", "support"]
ServiceManager = Literal["auto", "launchd", "systemd", "windows"]


@dataclass(frozen=True)
class ManagedService:
    name: str
    display_name: str
    group: ServiceGroup
    launchd_prefixes: tuple[str, ...] = ()
    systemd_units: tuple[str, ...] = ()
    windows_tasks: tuple[str, ...] = ()
    command_hint: str | None = None

    @property
    def launchd_labels(self) -> tuple[str, ...]:
        return self.launchd_labels_for_home(_active_nullion_home())

    def launchd_labels_for_home(self, home: Path) -> tuple[str, ...]:
        namespace = launchd_namespace(home)
        return tuple(f"{prefix}.nullion.{namespace}{self.name}" for prefix in self.launchd_prefixes)


@dataclass(frozen=True)
class ServiceRestartResult:
    service: str
    ok: bool
    message: str


MANAGED_SERVICES: tuple[ManagedService, ...] = (
    ManagedService(
        name="web",
        display_name="Web",
        group="core",
        launchd_prefixes=('com',),
        systemd_units=("nullion.service",),
        windows_tasks=("Nullion Web Dashboard",),
        command_hint="nullion-web",
    ),
    ManagedService(
        name="tray",
        display_name="Tray",
        group="core",
        launchd_prefixes=('com',),
        systemd_units=("nullion-tray.service",),
        windows_tasks=("Nullion Tray",),
        command_hint="nullion-tray",
    ),
    ManagedService(
        name="slack",
        display_name="Slack",
        group="chat",
        launchd_prefixes=('ai', 'com'),
        systemd_units=("nullion-slack.service",),
        windows_tasks=("Nullion Slack",),
        command_hint="nullion-slack",
    ),
    ManagedService(
        name="discord",
        display_name="Discord",
        group="chat",
        launchd_prefixes=('ai', 'com'),
        systemd_units=("nullion-discord.service",),
        windows_tasks=("Nullion Discord",),
        command_hint="nullion-discord",
    ),
    ManagedService(
        name="recovery",
        display_name="Recovery",
        group="support",
        launchd_prefixes=('ai',),
        systemd_units=("nullion-recovery.service",),
        windows_tasks=("Nullion Recovery",),
        command_hint="nullion-recovery",
    ),
    # Restart chat ingress last so a /restart command sent from Telegram/Slack/
    # Discord has the best chance to finish any acknowledgement before its own
    # adapter is replaced.
    ManagedService(
        name="telegram",
        display_name="Telegram",
        group="chat",
        launchd_prefixes=('ai', 'com'),
        systemd_units=("nullion-telegram.service",),
        windows_tasks=("Nullion Telegram",),
        command_hint="nullion-telegram",
    ),
)


def service_names(*, groups: set[ServiceGroup] | None = None) -> list[str]:
    if groups == {"chat"}:
        return ["telegram", "slack", "discord"]
    return [service.name for service in MANAGED_SERVICES if groups is None or service.group in groups]


def service_for_name(name: str) -> ManagedService:
    normalized = name.strip().lower()
    for service in MANAGED_SERVICES:
        if service.name == normalized:
            return service
    raise ValueError(f"Unknown service: {name}")


def launchd_plist_for_label(label: str) -> Path:
    return Path.home() / "Library" / "LaunchAgents" / f"{label}.plist"


def systemd_unit_path(unit: str) -> Path:
    return Path.home() / ".config" / "systemd" / "user" / unit


def launchd_available() -> bool:
    return sys.platform == "darwin" and shutil.which("launchctl") is not None


def systemd_available() -> bool:
    return sys.platform.startswith("linux")


def windows_tasks_available() -> bool:
    return os.name == "nt" and shutil.which("schtasks") is not None


def _run(args: list[str], *, timeout: float = 15.0) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, capture_output=True, text=True, check=False, timeout=timeout)


def _launchd_print(label: str) -> subprocess.CompletedProcess[str]:
    uid = os.getuid()
    return _run(["launchctl", "print", f"gui/{uid}/{label}"], timeout=10)


def _launchd_service_running(label: str) -> bool:
    return launchd_job_running(_launchd_print(label))


def launchd_job_running(printed: subprocess.CompletedProcess[str]) -> bool:
    # launchctl also prints nested resource-coalition states for the same job.
    lines = (printed.stdout or "").splitlines()
    state = next((line.strip() for line in lines if line.strip().startswith("state = ")), "")
    pid = next((line.strip().removeprefix("pid = ") for line in lines if line.strip().startswith("pid = ")), "")
    return printed.returncode == 0 and state == "state = running" and pid.isdecimal() and int(pid) > 0


def wait_for_readiness(check: Callable[[], bool], *, timeout: float, interval: float) -> bool:
    """Poll a read-only readiness probe within a single wait allowance."""
    if timeout <= 0:
        return False
    retry = Retrying(
        retry=retry_if_result(lambda ready: not ready),
        stop=stop_before_delay(timeout),
        wait=wait_fixed(interval),
        retry_error_callback=lambda _: False,
        sleep=time.sleep,
    )
    return retry(check)


def _wait_for_launchd_stopped(label: str, *, timeout: float = 10.0) -> bool:
    def is_stopped():
        printed = _launchd_print(label)
        if printed.returncode != 0:
            return True
        output = printed.stdout or ""
        return "state = running" not in output and "pid =" not in output

    return wait_for_readiness(is_stopped, timeout=timeout, interval=0.2)


def _wait_for_launchd_running(label: str, *, timeout: float = 10.0) -> bool:
    return wait_for_readiness(lambda: _launchd_service_running(label), timeout=timeout, interval=0.2)


def _launchd_bootstrap(uid: int, plist: Path, label: str) -> subprocess.CompletedProcess[str]:
    def unloaded(result: subprocess.CompletedProcess[str]) -> bool:
        return result.returncode != 0 and _launchd_print(label).returncode != 0

    retry = Retrying(
        retry=retry_if_result(unloaded), stop=stop_after_attempt(4), wait=wait_fixed(0.4),
        retry_error_callback=lambda state: state.outcome.result(), sleep=time.sleep,
    )
    return retry(_run, ["launchctl", "bootstrap", f"gui/{uid}", str(plist)], timeout=15)


def _stale_launchd_process_matchers(service: ManagedService) -> tuple[str, ...]:
    home = _active_nullion_home()
    venv_bin = home / "venv" / "bin"
    matchers: list[str] = []
    if service.command_hint:
        matchers.append(str(venv_bin / service.command_hint))
    if service.name == "web":
        matchers.append(f"{venv_bin / 'python'} -m nullion.web_app")
    if service.name == "tray":
        matchers.append(f"{venv_bin / 'python'} -m nullion.webview_app")
    return tuple(matchers)


def _stale_launchd_process_pids(service: ManagedService) -> list[int]:
    matchers = _stale_launchd_process_matchers(service)
    if not matchers:
        return []
    current_pid = os.getpid()
    result = _run(["ps", "-axo", "pid=,command="], timeout=10)
    if result.returncode != 0:
        return []
    pids: list[int] = []
    for line in (result.stdout or "").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        pid_text, _, command = stripped.partition(" ")
        try:
            pid = int(pid_text)
        except ValueError:
            continue
        if pid == current_pid:
            continue
        if any(matcher in command for matcher in matchers):
            pids.append(pid)
    return pids


def _terminate_stale_launchd_processes(service: ManagedService) -> None:
    pids = _stale_launchd_process_pids(service)
    if not pids:
        return
    for pid in pids:
        _run(["kill", "-TERM", str(pid)], timeout=3)

    def stopped() -> bool:
        return set(pids).isdisjoint(_stale_launchd_process_pids(service))

    if not wait_for_readiness(stopped, timeout=5, interval=0.2):
        # A process may have exited while a different worker remained alive.
        for pid in set(pids).intersection(_stale_launchd_process_pids(service)):
            _run(["kill", "-KILL", str(pid)], timeout=3)


def _check_launchd_owner(plist: Path, label: str, *, home: Path | None = None) -> None:
    """Never stop a job belonging to a different installation."""
    home = home or _active_nullion_home()
    check_installation(home)
    try:
        job = plistlib.loads(plist.read_bytes())
        env = job.get("EnvironmentVariables", {})
        owner = env.get("NULLION_HOME") or job.get("WorkingDirectory")
        if (job.get("Label") == label and isinstance(owner, str) and owner
                and Path(owner).expanduser().resolve() == home.resolve()
                and Path(job.get("WorkingDirectory", owner)).expanduser().resolve() == home.resolve()
                and Path(env.get("NULLION_ENV_FILE", home / ".env")).expanduser().parent.resolve() == home.resolve()):
            return
    except (OSError, ValueError, TypeError, AttributeError, plistlib.InvalidFileException):
        pass
    raise RuntimeError(f"Cannot confirm that {label} belongs to this Nullion installation.")


def _restart_launchd_service(service: ManagedService) -> str | None:
    uid = os.getuid()
    for label in service.launchd_labels:
        plist = launchd_plist_for_label(label)
        if not plist.exists():
            continue
        _check_launchd_owner(plist, label)
        target = f"gui/{uid}/{label}"
        if os.environ.get("XPC_SERVICE_NAME") == label:
            # bootout removes the very job executing this code. Its process
            # dies before bootstrap, leaving ingress permanently unloaded.
            # launchd owns replacement once kickstart is accepted, even when
            # that command terminates this caller before it can return.
            restarted = _run(["launchctl", "kickstart", "-k", target], timeout=15)
            if restarted.returncode != 0:
                raise RuntimeError(f"{service.display_name} self-restart failed ({label}).")
            return f"Restarted the {service.display_name} service ({label})."
        _run(["launchctl", "bootout", target], timeout=15)
        if not _wait_for_launchd_stopped(label, timeout=10):
            raise RuntimeError(f"{service.display_name} launchd service did not stop before restart ({label}).")
        _terminate_stale_launchd_processes(service)
        bootstrapped = _launchd_bootstrap(uid, plist, label)
        restarted = _run(["launchctl", "kickstart", "-k", target], timeout=15)
        if restarted.returncode != 0 and _launchd_print(label).returncode != 0:
            bootstrapped = _launchd_bootstrap(uid, plist, label)
            restarted = _run(["launchctl", "kickstart", "-k", target], timeout=15)
        if restarted.returncode == 0 and _wait_for_launchd_running(label, timeout=10):
            return f"Restarted the {service.display_name} service ({label})."
        if _launchd_service_running(label):
            return f"Restarted the {service.display_name} service ({label})."
        error = (
            restarted.stderr
            or restarted.stdout
            or bootstrapped.stderr
            or bootstrapped.stdout
            or "launchctl restart failed"
        ).strip()
        raise RuntimeError(f"{service.display_name} launchd restart failed for {label}: {error}")
    return None


def running_pid(name: str) -> int | None:
    """The process of a managed service, or None if it doesn't run or this system can't tell."""
    service = service_for_name(name)
    try:
        if launchd_available():
            for label in service.launchd_labels:
                plist = launchd_plist_for_label(label)
                if not plist.exists():
                    continue
                _check_launchd_owner(plist, label)
                printed = _launchd_print(label)
                if launchd_job_running(printed):
                    return int(next(line for line in printed.stdout.splitlines() if line.strip().startswith("pid = ")).split()[-1])
        elif systemd_available():
            for unit in service.systemd_units:
                shown = _run(["systemctl", "--user", "show", "--property=MainPID,WorkingDirectory", unit], timeout=10)
                facts = dict(line.split("=", 1) for line in shown.stdout.splitlines() if "=" in line)
                directory = facts.get("WorkingDirectory", "")
                if facts.get("MainPID", "0") != "0" and directory and Path(directory).resolve() == _active_nullion_home().resolve():
                    return int(facts["MainPID"])
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
        return None
    return None


def restarts_by_manager(name: str) -> bool:
    """Whether a service manager can restart this service. If not, its own process has to."""
    service = service_for_name(name)
    if launchd_available():
        return any(launchd_plist_for_label(label).exists() for label in service.launchd_labels)
    if systemd_available():
        return any(systemd_unit_path(unit).exists() for unit in service.systemd_units)
    return windows_tasks_available() and any(
        _run(["schtasks", "/Query", "/TN", task], timeout=10).returncode == 0 for task in service.windows_tasks)


def _systemd_unit_active(unit: str) -> bool:
    active = _run(["systemctl", "--user", "is-active", "--quiet", unit], timeout=10)
    return active.returncode == 0


def _wait_for_systemd_inactive(unit: str, *, timeout: float = 10.0) -> bool:
    return wait_for_readiness(lambda: not _systemd_unit_active(unit), timeout=timeout, interval=0.2)


def _wait_for_systemd_active(unit: str, *, timeout: float = 10.0) -> bool:
    return wait_for_readiness(lambda: _systemd_unit_active(unit), timeout=timeout, interval=0.2)


def _restart_systemd_service(service: ManagedService) -> str | None:
    for unit in service.systemd_units:
        info = _run(["systemctl", "--user", "show", "--property=WorkingDirectory",
                     "--value", unit], timeout=10)
        if info.returncode and not systemd_unit_path(unit).exists():
            continue
        directory = info.stdout.strip()
        if info.returncode or not directory or Path(directory).resolve() != _active_nullion_home().resolve():
            raise RuntimeError(f"Cannot verify ownership of the {service.display_name} systemd service.")
        stopped = _run(["systemctl", "--user", "stop", unit], timeout=20)
        if stopped.returncode:
            raise RuntimeError(f"Could not stop the {service.display_name} systemd service.")
        if not _wait_for_systemd_inactive(unit, timeout=10):
            raise RuntimeError(f"{service.display_name} systemd service did not stop before restart ({unit}).")
        result = _run(["systemctl", "--user", "start", unit], timeout=20)
        if result.returncode == 0 and _wait_for_systemd_active(unit, timeout=10):
            return f"Restarted the {service.display_name} service ({unit})."
        raise RuntimeError(f"Could not start the {service.display_name} systemd service.")
    return None


def _restart_windows_service(service: ManagedService, *, end_first: bool = True) -> str | None:
    from xml.etree import ElementTree

    for task in service.windows_tasks:
        query = _run(["schtasks", "/Query", "/TN", task, "/XML"], timeout=10)
        if query.returncode != 0:
            continue
        try:
            actions = ElementTree.fromstring(query.stdout).findall("./{*}Actions/*")
        except ElementTree.ParseError:
            actions = []
        command = actions[0].findtext("{*}Command", "") if len(actions) == 1 else ""
        wrapper = "start-nullion.bat" if service.name == "web" else f"start-nullion-{service.name}.bat"
        expected = _active_nullion_home().resolve() / wrapper
        if not command or Path(command.strip().strip('"')).resolve() != expected:
            raise RuntimeError(f"Cannot verify ownership of the {service.display_name} Windows task.")
        if end_first:
            _run(["schtasks", "/End", "/TN", task], timeout=10)
        started = _run(["schtasks", "/Run", "/TN", task], timeout=10)
        if started.returncode == 0:
            return f"Restarted the {service.display_name} service ({task})."
        raise RuntimeError(f"Could not start the {service.display_name} Windows task.")
    return None


def restart_managed_service(name: str, *, manager: ServiceManager = "auto") -> str:
    check_installation(_active_nullion_home())
    service = service_for_name(name)
    if not service_enabled(service):
        raise RuntimeError(f"{service.display_name} is disabled or incomplete.")
    message: str | None = None
    if manager == "launchd" or (manager == "auto" and launchd_available()):
        message = _restart_launchd_service(service)
    elif manager == "systemd" or (manager == "auto" and systemd_available()):
        message = _restart_systemd_service(service)
    elif manager == "windows" or (manager == "auto" and windows_tasks_available()):
        message = _restart_windows_service(service)
    else:
        raise RuntimeError("No supported service manager is available.")
    if message:
        return message
    raise FileNotFoundError(f"No managed service is installed for {service.display_name}.")


class _ManagedServicesRestartState(TypedDict, total=False):
    names: list[str]
    groups: set[ServiceGroup] | None
    continue_on_error: bool
    manager: ServiceManager
    index: int
    results: list[ServiceRestartResult]


def _chat_service_enabled_from_env(name: str) -> bool:
    if name == "telegram":
        return bool(os.environ.get("NULLION_TELEGRAM_BOT_TOKEN", "").strip())
    if name == "slack":
        enabled = os.environ.get("NULLION_SLACK_ENABLED", "false").strip().lower() not in {"0", "false", "no", "off"}
        return enabled and bool(os.environ.get("NULLION_SLACK_BOT_TOKEN", "").strip() and os.environ.get("NULLION_SLACK_APP_TOKEN", "").strip())
    if name == "discord":
        enabled = os.environ.get("NULLION_DISCORD_ENABLED", "false").strip().lower() not in {"0", "false", "no", "off"}
        return enabled and bool(os.environ.get("NULLION_DISCORD_BOT_TOKEN", "").strip())
    return False


def _discord_access_configured_from_env() -> bool:
    from nullion.config import DiscordSettings, NullionSettings
    from nullion.discord_app import discord_authorized_user_configured
    settings = NullionSettings(discord=DiscordSettings(
        operator_user_id=os.environ.get("NULLION_DISCORD_OPERATOR_USER_ID", "").strip() or None))
    return discord_authorized_user_configured(settings)


def _tokens_set(*names: str) -> bool:
    """A token that cannot be read now counts as set. Otherwise its service would silently keep running old code."""
    if all(os.environ.get(name, "").strip() for name in names):
        return True
    from nullion.admin_settings import env_path
    from nullion.env_secrets import SecretsUnavailable, load_secrets

    try:
        load_secrets(env_path())
    except SecretsUnavailable:
        return True
    return False


def _chat_service_configured_from_env(name: str) -> tuple[bool, str]:
    if name == "telegram":
        if os.environ.get("NULLION_TELEGRAM_OPERATOR_CHAT_ID", "").strip() and _tokens_set("NULLION_TELEGRAM_BOT_TOKEN"):
            return True, "Configured"
        return False, "Not configured"
    if name == "slack":
        if os.environ.get("NULLION_SLACK_ENABLED", "false").strip().lower() in {"0", "false", "no", "off"}:
            return False, "Disabled"
        if _tokens_set("NULLION_SLACK_BOT_TOKEN", "NULLION_SLACK_APP_TOKEN"):
            return True, "Configured"
        return False, "Needs tokens"
    if name == "discord":
        if os.environ.get("NULLION_DISCORD_ENABLED", "false").strip().lower() in {"0", "false", "no", "off"}:
            return False, "Disabled"
        if not _tokens_set("NULLION_DISCORD_BOT_TOKEN"):
            return False, "Needs token"
        if not _discord_access_configured_from_env():
            return False, "Needs authorized user"
        return True, "Configured"
    return False, "Disabled"


def service_enabled(service: ManagedService) -> bool:
    return service.group != "chat" or _chat_service_configured_from_env(service.name)[0]


def _managed_services_restart_prepare_node(state: _ManagedServicesRestartState) -> dict[str, object]:
    names = state.get("names")
    groups = state.get("groups")
    targets = list(names) if names is not None else service_names(groups=groups)
    targets = [name for name in targets if service_enabled(service_for_name(name))]
    return {"names": targets, "index": 0, "results": []}


def _managed_services_restart_route_next(state: _ManagedServicesRestartState) -> str:
    return "restart_one" if int(state.get("index") or 0) < len(state.get("names") or []) else END


def _managed_services_restart_one_node(state: _ManagedServicesRestartState) -> dict[str, object]:
    names = list(state.get("names") or [])
    index = int(state.get("index") or 0)
    results = list(state.get("results") or [])
    if index >= len(names):
        return {"index": index, "results": results}
    name = names[index]
    manager = state.get("manager") or "auto"
    continue_on_error = bool(state.get("continue_on_error", True))
    try:
        message = restart_managed_service(name, manager=manager)
    except Exception as exc:
        if not continue_on_error:
            raise
        results.append(ServiceRestartResult(service=name, ok=False, message=str(exc)))
    else:
        results.append(ServiceRestartResult(service=name, ok=True, message=message))
    return {"index": index + 1, "results": results}


@lru_cache(maxsize=1)
def _compiled_managed_services_restart_graph():
    graph = StateGraph(_ManagedServicesRestartState)
    graph.add_node("prepare", _managed_services_restart_prepare_node)
    graph.add_node("restart_one", _managed_services_restart_one_node)
    graph.add_edge(START, "prepare")
    graph.add_conditional_edges("prepare", _managed_services_restart_route_next, {"restart_one": "restart_one", END: END})
    graph.add_conditional_edges("restart_one", _managed_services_restart_route_next, {"restart_one": "restart_one", END: END})
    return graph.compile()


def restart_managed_services(
    names: list[str] | tuple[str, ...] | None = None,
    *,
    groups: set[ServiceGroup] | None = None,
    continue_on_error: bool = True,
    manager: ServiceManager = "auto",
) -> list[ServiceRestartResult]:
    check_installation(_active_nullion_home())
    browser = restart_browser_for_full_restart() if names is None and groups is None else None
    final_state = _compiled_managed_services_restart_graph().invoke(
        {
            "names": list(names) if names is not None else None,
            "groups": groups,
            "continue_on_error": continue_on_error,
            "manager": manager,
        },
        config={"configurable": {"thread_id": "managed-services-restart"}},
    )
    results = list(final_state.get("results") or [])
    return [browser, *results] if browser is not None else results


def start_stopped_services(*, port: int) -> bool:
    """Start what belongs to this installation and doesn't run, for a window that finds no Nullion.

    Returns whether something was started. A program that runs keeps running, because it may be in the middle of a job.
    """
    from nullion import updater

    home = _active_nullion_home()
    check_installation(home)
    with suppress(FileNotFoundError):
        # An installer replaces the files. If it broke off, the file it left counts for half an hour.
        if 0 <= time.time() - (home / "installing").stat().st_mtime < 1800:
            return False
    if not updater.update_lock_is_free() or running_pid("web"):
        return False  # The update starts everything itself, or the web app is just coming up.
    if not restarts_by_manager("web"):
        # Set up without auto-start. The installer starts the web app like this, too.
        with (home / "logs" / "nullion.log").open("a", encoding="utf-8") as output:
            subprocess.Popen(
                [sys.executable, "-m", "nullion.web_app", "--port", str(port), "--checkpoint", str(home / "runtime.db"),
                 "--env-file", str(home / ".env")],
                cwd=home, stdin=subprocess.DEVNULL, stdout=output, stderr=output,
                **({"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.CREATE_NO_WINDOW}
                   if os.name == "nt" else {"start_new_session": True}))
        return True
    if windows_tasks_available():
        # Windows can't tell which of them run, but it ignores the start of a task that already runs.
        for service in MANAGED_SERVICES:
            if service_enabled(service):
                _restart_windows_service(service, end_first=False)
        return True
    stopped = [name for name in service_names() if restarts_by_manager(name) and running_pid(name) is None]
    return any(result.ok for result in restart_managed_services(stopped))


def restart_browser_for_full_restart() -> ServiceRestartResult | None:
    from nullion.plugins.browser_plugin.desktop_restart import restart_managed_desktop_browser

    try:
        check_installation(_active_nullion_home())
        restarted = restart_managed_desktop_browser()
    except Exception as exc:
        import logging

        logging.getLogger(__name__).warning("Managed browser restart failed", exc_info=True)
        message = str(exc) if isinstance(exc, RuntimeError) else ""
        return ServiceRestartResult("browser", False, message or "Could not complete the managed browser restart.")
    if restarted:
        return ServiceRestartResult("browser", True, "Restarted the managed browser with its old tabs closed.")
    return None


def successful_restart_message(results: list[ServiceRestartResult]) -> str:
    if not any(result.ok and result.service != "browser" for result in results):
        return ""
    return " ".join(result.message if result.ok else f"{result.service} — {result.message}" for result in results)


__all__ = [
    "MANAGED_SERVICES",
    "ManagedService",
    "ServiceRestartResult",
    "ServiceManager",
    "launchd_available",
    "launchd_plist_for_label",
    "restart_managed_service",
    "restart_managed_services",
    "start_stopped_services",
    "service_for_name",
    "service_names",
    "successful_restart_message",
    "systemd_available",
    "systemd_unit_path",
    "windows_tasks_available",
]
