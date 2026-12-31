"""The last step of every update: restart Nullion, check it, and bring the old version back if the new one doesn't run.

The program that runs the update ends in this restart, so the step has a process of its own. It holds the update lock and
the hold on scheduled tasks until Nullion runs again. It loads all its code first, because it may replace files itself.
"""
from __future__ import annotations

import asyncio
from contextlib import suppress
from functools import partial
from importlib import import_module
import json
import logging
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time

from nullion import cron_scheduler_state as scheduler
from nullion import desktop_entrypoint, gateway_notifications, service_control, updater
from nullion import telegram_formatting, telegram_transport  # noqa: F401
from nullion.config import load_env_file_into_environ
from nullion.plugins.browser_plugin import desktop_restart  # noqa: F401
from nullion.update_notifications import update_text, update_tips

log = logging.getLogger(__name__)
_REPLY_SECONDS = 5.0  # The answer of the old program still has to reach the chat.
_LOCK_SECONDS = 900
_READY_SECONDS = 180.0  # A busy computer needs more than a minute for the first start of new code.
_LOAD_SECONDS = 30.0
_SEND_SECONDS = 30.0
_CLOSING = ("online", "restored", "restart_failed", "not_running")
_STABLE_SECONDS = 8.0  # A program that ends right after its start gets a new pid within this time.


def start(plan: dict) -> None:
    """Start the last step outside the caller's service, whose end must not end it."""
    command = [sys.executable, "-m", "nullion.update_restart", json.dumps(plan)]
    if os.environ.get("INVOCATION_ID") and shutil.which("systemd-run"):
        # systemd ends every process of a unit with it, except one in a scope of its own.
        command = ["systemd-run", "--user", "--scope", "--quiet", "--collect", *command]
    options = ({"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.CREATE_NO_WINDOW}
               if os.name == "nt" else {"start_new_session": True})
    ready = _ready_file()
    ready.parent.mkdir(parents=True, exist_ok=True)
    ready.unlink(missing_ok=True)
    # Some systems have no scopes for users. There the plain command follows.
    # An old updater ends the step that calls this after 45 seconds, so it gets less time.
    for attempt in (command, command[5:]) if command[0] == "systemd-run" else (command,):
        with (ready.parent / "update-restart.log").open("a", encoding="utf-8") as output:
            process = subprocess.Popen(attempt, stdin=subprocess.DEVNULL, stdout=output, stderr=output,
                                       cwd=updater._install_dir(), **options)
        service_control.wait_for_readiness(lambda: ready.exists() or process.poll() is not None,
                                           timeout=5.0 if plan.get("old_updater") else _LOAD_SECONDS, interval=0.1)
        if ready.exists() or process.poll() is None:
            return
    raise OSError(f"the program for the restart did not start. The reason is in {ready.parent / 'update-restart.log'}")


def _ready_file() -> Path:
    """The new process creates it once it has loaded its code."""
    return updater._install_dir() / "logs" / "update-restart.ready"


def wait_for_end(started: str, *, timeout: float = 600.0):
    """The closing message of the update that began at this moment. For the command line, which has no chat."""
    found = []

    def ended() -> bool:
        found[:] = [event for event in gateway_notifications.list_gateway_lifecycle_events()
                    if event.kind in _CLOSING and event.created_at > started]
        return bool(found)

    if service_control.wait_for_readiness(ended, timeout=timeout, interval=1.0):
        return found[-1]
    return gateway_notifications.GatewayLifecycleEvent("", "restart_failed", "Nullion did not say that it is back. The logs "
        f"are in {updater._install_dir() / 'logs'}.", "")


def start_for_old_updater(checkpoint: Path) -> None:
    """Up to v0.13.1 the updater leaves the restart to the person. Its migration step is the first new code that runs."""
    if updater.update_lock_is_free():
        return  # An installer runs the migration, not an update. It restarts Nullion itself.
    snapshots = sorted(updater._backup_dir().glob("2*"))
    snapshot = snapshots[-1] if snapshots else None
    before = ""
    # A rollback goes to the first of these that exists.
    for name in ("rollback_git_commit.txt", "git_commit.txt") if snapshot else ():
        with suppress(OSError):
            before = before or (snapshot / name).read_text(encoding="utf-8").strip()
    start({"from": updater._version_label(before) if before else "", "to": updater._version_label(),
           "from_commit": before, "commit": updater._current_commit_full(), "snapshot": str(snapshot or ""), "checkpoint": str(checkpoint),
           "port": _web_port(), "old_updater": True})


def _web_port() -> int:
    from nullion.cli import _default_web_port

    return _default_web_port()


def _web_pid(port: int) -> int | None:
    import urllib.request

    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/health", timeout=3) as reply:
            health = json.loads(reply.read())
        # "waiting" is a new version that came up and can't read its key yet, for example while the Keychain is locked.
        return int(health["pid"]) if health.get("status") in {"ok", "waiting"} else None
    except Exception:
        return None


def _running(port: int) -> dict[str, int]:
    """The programs that run now. Web counts only once it answers."""
    pids = {name: service_control.running_pid(name) for name in service_control.service_names() if name != "web"}
    pids["web"] = _web_pid(port)
    return {name: pid for name, pid in pids.items() if pid}


def _restart(before: dict[str, int], port: int) -> str:
    """Restart everything. Returns which of the programs that ran before don't run afterwards."""
    try:
        for result in service_control.restart_managed_services(continue_on_error=True):
            log.info("%s: %s", result.service, result.message)
    except Exception:
        log.exception("The services could not be restarted")
        return ", ".join(before) or "Nullion"
    missing: list[str] = []

    def ready() -> bool:
        now = _running(port)
        missing[:] = [name for name, pid in before.items() if now.get(name) in (None, pid)]
        return not missing

    if service_control.wait_for_readiness(ready, timeout=_READY_SECONDS, interval=1.0):
        first = _running(port)
        time.sleep(_STABLE_SECONDS)
        now = _running(port)
        missing[:] = [name for name in before if now.get(name) is None or now.get(name) != first.get(name)]
    return ", ".join(missing)


def _other_apps(settings) -> list:
    """The senders of the chat apps besides Telegram that are switched on. Their code is loaded with the first call."""
    needed = {"slack": ("slack_sdk.web.async_client", "nullion.markdown_tables"), "discord": ("discord",)}
    found = []
    for name, modules in needed.items():
        app = getattr(settings, name)
        if app.enabled and app.bot_token:
            try:
                for module in modules:
                    import_module(module)
                found.append((name, import_module(f"nullion.{name}_app").send_owner_message))
            except Exception:
                log.warning("The message about the update can't go to %s", name, exc_info=True)
    if settings.phone.enabled:
        found.append(("phone", import_module("nullion.phone_app").send_owner_message))
    return found


def _say(kind: str, words, settings, tips: str = "") -> None:
    """Tell the web chat and every chat app. Only the owner of this installation can act on a problem or a tip.

    ``words`` gives the text for a channel, because each app writes a command in its own way."""
    text = words(channel="telegram")
    for_owner = f"{text}\n\n{tips}" if tips else text
    plain = re.sub(r"\n+", " · ", re.sub(r"\[([^\]]+)\]\(([^)]+)\)", r"\1: \2", for_owner).replace("**", ""))
    gateway_notifications.record_gateway_lifecycle_event(kind, plain)
    gateway_notifications.notify_telegram_gateway_event(for_owner, settings=settings, async_delivery=False, to="owner")
    if kind == "online":
        gateway_notifications.notify_telegram_gateway_event(text, settings=settings, async_delivery=False, to="others")
    for name, send in _other_apps(settings):
        try:
            asyncio.run(asyncio.wait_for(send(settings, words(channel=name), tips), _SEND_SECONDS))
        except Exception:
            log.warning("The message about the update did not reach %s", name, exc_info=True)


def _tips(old: str, new: str) -> str:
    try:
        return update_tips(old, new)
    except Exception:  # A tip is never worth a wrong word about the update itself.
        log.warning("The tips of the update could not be read", exc_info=True)
        return ""


def _restarted_since(moment: str) -> bool:
    return any(event.kind == "restarting" and event.created_at > moment
               for event in gateway_notifications.list_gateway_lifecycle_events())


def _changed_since(commit: str) -> str:
    """Why going back would destroy somebody's work, or nothing."""
    if updater._current_commit_full() != commit:
        return "another version was installed in the meantime"
    code, changes = updater._git("status", "--porcelain", "--untracked-files=no")
    return "the installed files have local changes" if code or changes else ""


def finish(plan: dict) -> str:
    """Do the last step and return the kind of its closing message. Chat was promised one, so every fault is said there."""
    settings = gateway_notifications._load_notification_settings()
    gateway_notifications._compiled_gateway_notification_graph()
    update_text("unclear")  # The words and the chat apps are loaded before a way back replaces files.
    _other_apps(settings)
    try:
        return _finish(plan, settings)
    except Exception as exc:
        log.exception("The last step of the update failed")
        _say("restart_failed", partial(update_text, "unclear", detail=str(exc)), settings)
        return "restart_failed"


def _finish(plan: dict, settings) -> str:
    port, store = int(plan["port"]), updater._job_store(plan.get("checkpoint"))
    old, new = plan.get("from") or "the previous version", plan.get("to") or "the new version"
    before, started = _running(port), gateway_notifications._now()
    lock = updater.update_lock(wait_seconds=_LOCK_SECONDS)
    if not lock.acquire():
        raise RuntimeError("The update did not end.")
    try:
        if plan["commit"] != (found := updater._current_commit_full()):
            if plan.get("old_updater") and found == plan.get("from_commit"):
                return ""  # The old updater went back to the version that still runs.
            _say("restart_failed", partial(update_text, "unclear", detail=f"Another version than {new} is installed now, so nothing was "
                                               "changed or restarted."), settings)
            return "restart_failed"
        if store:
            scheduler.take_over_update(store)
        time.sleep(_REPLY_SECONDS)
        if plan.get("old_updater"):
            deadline = time.monotonic() + updater._WAIT_SECONDS
            while store and scheduler.running_jobs(store) and not _restarted_since(started) and time.monotonic() < deadline:
                time.sleep(updater._WAIT_POLL_SECONDS)
            if _restarted_since(started):
                return ""  # The person was faster.
        by_hand = ""
        if before.get("web") and before["web"] == _web_pid(port) and not service_control.restarts_by_manager("web"):
            del before["web"]
            by_hand = "The web app was started by hand. Stop it and start it again, because it still runs the old version."
        gateway_notifications.record_gateway_lifecycle_event("restarting", f"Nullion restarts on {new}.")
        with suppress(Exception):
            desktop_entrypoint.schedule_desktop_reload(port=port, delay_seconds=10)
        missing = _restart(before, port)
        if not before and not missing and not _running(port):
            kind = "not_running"
            words = partial(str.format, "{0} is installed. Nullion was not running, so there was nothing to restart.", new)
        elif not missing:
            kind, words = "online", partial(update_text, "done", latest=new, detail=by_hand)
        else:
            kind, reason = "restart_failed", f"Not running: {missing}."
            log.error("Not running after the update: %s", missing)
            snapshot = Path(plan["snapshot"]) if plan.get("snapshot") else None
            if changed := _changed_since(plan["commit"]):
                words = partial(update_text, "unclear", detail=f"{reason} {old} was not brought back, because {changed}.")
            elif snapshot and snapshot.is_dir() and updater.rollback(snapshot) and not (missing := _restart(before, port)):
                kind, words = "restored", partial(update_text, "failed", current=old, detail=f"{new} did not start.")
            else:
                words = partial(update_text, "unclear", detail=f"Not running: {missing}." if missing else reason)
        _say(kind, words, settings, _tips(old, new) if kind == "online" else "")
        return kind
    finally:
        if store:
            scheduler.end_update(store, restart_follows=False)
        lock.release()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ready_file = _ready_file()
    # The command line has none of the settings that a service gets.
    if env_path := updater._default_env_path():
        load_env_file_into_environ(env_path)
    ready_file.touch()
    ended = finish(json.loads(sys.argv[1]))
    log.info("Finished: %s", ended or "nothing to do")
