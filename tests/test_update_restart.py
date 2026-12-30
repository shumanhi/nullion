"""An update waits for running jobs and then restarts, so running code never loads replaced files."""
import asyncio
from datetime import timedelta
from functools import partial
import io
import itertools
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
from types import SimpleNamespace

import pytest

from nullion import cli, cron_scheduler_state as scheduler, gateway_notifications, operator_commands, service_control, update_restart, updater
from nullion.crons import _CRON_COLLECTION, CronJob
from nullion.update_notifications import update_text


@pytest.fixture
def release(tmp_path, monkeypatch):
    """An installed v1.0.0 with a newer v1.1.0, as real git repositories. Only pip, migration and start check stand in."""
    source, module = tmp_path / "source", "src/nullion/part.py"

    def git(*args):
        return subprocess.run(["git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", *args],
                              cwd=source, check=True, text=True, capture_output=True).stdout

    (source / "src/nullion").mkdir(parents=True)
    git("init", "-b", "main")
    for version in ("v1.0.0", "v1.1.0"):
        (source / module).write_text(f"VERSION = '{version}'\n")
        git("add", "."), git("commit", "-m", version), git("tag", version)
    subprocess.run(["git", "clone", "--bare", str(source), str(tmp_path / "remote.git")], check=True, capture_output=True)
    git("remote", "add", "origin", str(tmp_path / "remote.git"))
    git("reset", "--hard", "v1.0.0")
    store = tmp_path / "runtime.db"
    scheduler.write_limit(store, 4)
    for key, value in {"NULLION_SRC_DIR": source, "NULLION_INSTALL_DIR": tmp_path / "install", "NULLION_HOME": tmp_path,
                       "NULLION_CHECKPOINT_PATH": store, "NULLION_KEY_STORAGE": "local"}.items():
        monkeypatch.setenv(key, str(value))
    monkeypatch.setattr(updater, "_install_updated_dependencies", lambda src: SimpleNamespace(returncode=0, stderr=""))
    monkeypatch.setattr(updater, "_verify_pdf_runtime_dependencies", lambda: None)
    monkeypatch.setattr(updater, "_install_playwright_chromium", lambda: None)
    monkeypatch.setattr(updater, "fresh_post_update_migrations", lambda **kwargs: {})
    monkeypatch.setattr(updater, "fresh_health_check", lambda **kwargs: True)
    monkeypatch.setattr(updater, "_WAIT_POLL_SECONDS", 0.02)
    plans = []
    monkeypatch.setattr(update_restart, "start", plans.append)
    return SimpleNamespace(plans=plans, store=store, git=git, version=lambda: (source / module).read_text().split("'")[1])


def update(release, **kwargs):
    said = []
    result = asyncio.run(updater.run_update(checkpoint_path=release.store, emit=said.append, **kwargs))
    return result, [step.step for step in said]


def starts(store, job_id):
    with scheduler.execution_lease(store, job_id) as started:
        return started


def test_an_update_waits_for_a_running_job_and_lets_no_other_start(release):
    seen, steps, running, finish = [], [], threading.Event(), threading.Event()

    def report():
        with scheduler.execution_lease(release.store, "report"):
            running.set()
            finish.wait(20)

    def look(progress):
        steps.append(progress.step)
        if progress.step == "wait" and not finish.is_set():
            seen.append((release.version(), starts(release.store, "other")))
            finish.set()

    job = threading.Thread(target=report)
    job.start()
    assert running.wait(10)
    result = asyncio.run(updater.run_update(checkpoint_path=release.store, emit=look))
    job.join()
    assert seen == [("v1.0.0", False)]
    assert steps.index("wait") < steps.index("snapshot") < steps.index("apply")
    assert result.restart_needed and release.version() == "v1.1.0"
    plan, = release.plans
    assert (plan["from"], plan["to"], plan["commit"]) == ("v1.0.0", "v1.1.0", release.git("rev-parse", "HEAD").strip())
    assert plan["snapshot"] == result.snapshot_path
    # The hold stays until the restart, but never for long.
    assert scheduler.update_running(release.store)
    with scheduler.connection(release.store) as conn:
        until = conn.execute("SELECT expires_at FROM cron_execution_leases").fetchone()[0]
    assert until < (scheduler.now() + timedelta(seconds=130)).isoformat()


def test_a_job_that_takes_too_long_stops_the_update_and_nothing_changes(release, monkeypatch):
    monkeypatch.setattr(updater, "_WAIT_SECONDS", 0.05)
    with scheduler.execution_lease(release.store, "report"):
        result, steps = update(release)
        assert scheduler.running_jobs(release.store) == ["report"]
    assert not result.success and result.nothing_changed and not result.restart_needed
    assert "1 scheduled task" in result.error and "snapshot" not in steps
    assert release.version() == "v1.0.0" and not scheduler.update_running(release.store)


def test_a_scheduled_job_is_not_claimed_during_an_update_and_runs_afterwards(release):
    due = (scheduler.now() - timedelta(minutes=1)).isoformat()
    job = CronJob.from_dict({"id": "report", "name": "Report", "schedule": "0 7 * * *", "task": "Report", "enabled": True,
                             "next_run": due, "created_at": due})
    with scheduler.connection(release.store) as conn:
        conn.execute("CREATE TABLE reminders_crons (collection TEXT, item_key TEXT, payload TEXT, updated_at TEXT)")
        conn.execute("INSERT INTO reminders_crons VALUES (?,?,?,?)", (_CRON_COLLECTION, job.id, json.dumps(job.to_dict()), due))
    assert scheduler.begin_update(release.store)
    assert scheduler.claim_scheduled(release.store, job, 4) is None
    scheduler.end_update(release.store, restart_follows=False)
    assert scheduler.claim_scheduled(release.store, job, 4) is not None


def test_the_new_process_ends_the_hold_of_the_old_one(release):
    ended = subprocess.Popen(["true"])
    ended.wait()
    with scheduler.connection(release.store) as conn:
        conn.execute("INSERT INTO cron_execution_leases VALUES (?,?,?)",
                     (scheduler.UPDATE_HOLD, f"manual:{ended.pid}:x", scheduler.expiry()))
    with scheduler.execution_lease(release.store, "report") as started:
        assert started


def test_an_update_waits_for_a_request_but_not_for_its_own_command():
    from nullion.turn_dispatch_graph import AsyncTurnDispatchTracker, running_requests

    async def scenario():
        before, tracker = running_requests(), AsyncTurnDispatchTracker()
        await tracker.register("telegram:1", "/update", turn_id="command")
        assert running_requests() == before
        await tracker.register("telegram:2", "Züge nach Köln", turn_id="question")
        assert running_requests() == before + 1
        await tracker.finish("telegram:2", "question")
        assert running_requests() == before
        await tracker.register("telegram:3", "abandoned", turn_id="left")
        return tracker, before

    tracker, before = asyncio.run(scenario())
    # Its event loop is closed, so nothing works on the last one any more.
    assert running_requests() == before and tracker.running() == 0


@pytest.mark.parametrize("same", [True, False])
def test_only_changed_files_need_a_restart_after_a_rollback(release, monkeypatch, same):
    if not same:
        # A changed copy goes back to the release, which is not the code that runs.
        (release.store.parent / "source/src/nullion/part.py").write_text("VERSION = 'changed'\n")
    monkeypatch.setattr(updater, "fresh_health_check", lambda **kwargs: False)
    monkeypatch.setattr(updater, "rollback", lambda snap: bool(release.git("reset", "--hard", "v1.0.0")))
    result, _ = update(release)
    assert result.rolled_back and result.restart_needed is not same and release.version() == "v1.0.0"
    assert scheduler.update_running(release.store) is not same
    # There is nothing older to go back to.
    assert [plan["snapshot"] for plan in release.plans] == ([] if same else [""])


def test_the_current_version_needs_no_wait_and_no_restart(release):
    release.git("reset", "--hard", "v1.1.0")
    with scheduler.execution_lease(release.store, "report"):
        result, steps = update(release)
    assert result.success and not result.restart_needed and set(steps) == {"fetch"}


def test_a_failure_inside_the_update_lets_jobs_start_again(release, monkeypatch):
    monkeypatch.setattr(updater, "_compiled_update_workflow_graph", lambda: SimpleNamespace(ainvoke=broken))

    async def broken(*args, **kwargs):
        scheduler.begin_update(release.store)
        raise RuntimeError("fixture")

    with pytest.raises(RuntimeError):
        update(release)
    assert not scheduler.update_running(release.store)


def test_the_chat_command_says_that_the_restart_comes(release):
    def send():
        runtime, shown = SimpleNamespace(checkpoint=lambda: None, checkpoint_path=release.store), []
        return operator_commands._update_app(runtime, activity_callback=lambda event: shown.append(event["text"])), shown

    reply, shown = send()
    assert shown == [update_text("checking"), update_text("installing", latest="v1.1.0")] and reply == shown[-1]
    assert send()[0] == update_text("current", current="v1.1.0") and len(release.plans) == 1


def test_the_chat_command_says_why_nothing_changed(release, monkeypatch):
    monkeypatch.setattr(updater, "_WAIT_SECONDS", 0.05)
    shown, runtime = [], SimpleNamespace(checkpoint=lambda: None, checkpoint_path=release.store)
    with scheduler.execution_lease(release.store, "report"):
        reply = operator_commands._update_app(runtime, activity_callback=lambda event: shown.append(event["text"]))
    assert shown == [update_text("checking"), update_text("waiting", latest="v1.1.0")]
    assert reply == update_text("busy", current="v1.0.0")
    monkeypatch.setattr(updater, "fresh_health_check", lambda **kwargs: False)
    monkeypatch.setattr(updater, "rollback", lambda snap: bool(release.git("reset", "--hard", "v1.0.0")))
    assert operator_commands._update_app(runtime) == update_text(
        "failed", current="v1.0.0", detail="Health check failed after update.")
    monkeypatch.setattr(updater, "rollback", lambda snap: False)
    assert "didn’t finish" in operator_commands._update_app(runtime)


@pytest.mark.parametrize("kind,code", [("online", 0), ("not_running", 0), ("restored", 1), ("restart_failed", 1)])
def test_the_command_line_shows_how_the_restart_ended(release, monkeypatch, capsys, kind, code):
    monkeypatch.setattr("builtins.input", lambda *args: pytest.fail("asked"))
    monkeypatch.setattr(update_restart, "start",
                        lambda plan: gateway_notifications.record_gateway_lifecycle_event(kind, "closing message"))
    with pytest.raises(SystemExit) as stopped:
        cli._run_update_cli()
    assert stopped.value.code == code and "closing message" in capsys.readouterr().out


@pytest.fixture
def services(release, monkeypatch):
    """Installed services whose programs either start or don't."""
    state = SimpleNamespace(pids={"web": 1, "telegram": 2}, starts=lambda: True, restarts=0, said=[], managed=True, held=[])

    new_pids = itertools.count(100)

    def restart(**kwargs):
        state.restarts += 1
        state.held.append(scheduler.update_running(release.store))
        for name in state.pids if state.managed else ():
            state.pids[name] = next(new_pids) if name == "web" or state.starts() else None
        return []

    monkeypatch.setattr(service_control, "restart_managed_services", restart)
    monkeypatch.setattr(service_control, "running_pid", lambda name: state.pids.get(name))
    monkeypatch.setattr(service_control, "restarts_by_manager", lambda name: state.managed)
    monkeypatch.setattr(update_restart, "_web_pid", lambda port: state.pids.get("web"))
    monkeypatch.setattr(update_restart, "_say", lambda kind, words, settings, tips="":
                        state.said.append((words(channel="telegram"), tips) if tips else words(channel="telegram")))
    monkeypatch.setattr(update_restart.desktop_entrypoint, "schedule_desktop_reload", lambda **kwargs: None)
    for name, seconds in {"_REPLY_SECONDS": 0, "_STABLE_SECONDS": 0, "_READY_SECONDS": 1.5}.items():
        monkeypatch.setattr(update_restart, name, seconds)
    monkeypatch.setattr(updater, "_restore_snapshot_requirements", lambda path: SimpleNamespace(returncode=0, stderr=""))
    return state


def test_the_closing_message_names_the_new_version(release, services):
    update(release)
    assert update_restart.finish(release.plans[0]) == "online"
    assert services.said[-1] == update_text("done", latest="v1.1.0") and services.held == [True]
    assert not scheduler.update_running(release.store)


def test_the_closing_message_ends_with_the_tips_of_the_new_version(release, services):
    tips = [{"version": "v1.1.0", "text": "Look at **this**."}]
    release.git("reset", "-q", "--hard", "v1.1.0")
    folder = updater._src_dir() / "docs/releases"
    folder.mkdir(parents=True)
    (folder / "tips.json").write_text(json.dumps(tips))
    release.git("add", "."), release.git("commit", "-qm", "tips"), release.git("tag", "-f", "v1.1.0")
    release.git("push", "-qf", "origin", "main", "v1.1.0"), release.git("reset", "-q", "--hard", "v1.0.0")
    update(release)
    assert update_restart.finish(release.plans[0]) == "online"
    text, shown = services.said[-1]
    assert text == update_text("done", latest="v1.1.0") and "Look at **this**." in shown


def test_a_version_that_does_not_start_gives_way_to_the_old_one(release, services, monkeypatch):
    services.starts = lambda: release.version() == "v1.0.0"
    loaded, go_back = [], updater.rollback

    def rollback(snap):
        done = go_back(snap)
        loaded.append(set(sys.modules))
        return done

    monkeypatch.setattr(updater, "rollback", rollback)
    update(release)
    assert update_restart.finish(release.plans[0]) == "restored"
    # From here on the files are the old ones, so this process must not load any of them.
    assert not [name for name in set(sys.modules) - loaded[0] if name.startswith("nullion")]
    assert release.version() == "v1.0.0" and services.restarts == 2 and all(services.pids.values())
    assert services.said[-1] == update_text("failed", current="v1.0.0", detail="v1.1.0 did not start.")


def test_services_that_cannot_be_restarted_bring_the_old_files_back_and_say_so(release, services, monkeypatch):
    def broken(**kwargs):
        raise RuntimeError("fixture")

    update(release)
    monkeypatch.setattr(service_control, "restart_managed_services", broken)
    assert update_restart.finish(release.plans[0]) == "restart_failed"
    assert services.said[-1].startswith(update_text("unclear")) and "Not running: telegram, web" in services.said[-1]
    # The programs that still run have their own files again.
    assert release.version() == "v1.0.0" and not scheduler.update_running(release.store)


def test_every_fault_of_the_last_step_is_said(release, services, monkeypatch):
    update(release)
    monkeypatch.setattr(update_restart, "_LOCK_SECONDS", 0)
    lock = updater.update_lock()
    assert lock.acquire()
    assert update_restart.finish(release.plans[0]) == "restart_failed"
    lock.release()
    assert services.said == [update_text("unclear") + "\nThe update did not end."]


def test_a_failure_of_both_versions_is_said(release, services):
    services.starts = lambda: False
    update(release)
    assert update_restart.finish(release.plans[0]) == "restart_failed"
    assert "Not running: telegram" in services.said[-1] and not scheduler.update_running(release.store)


@pytest.mark.parametrize("what", ["local changes", "another version"])
def test_somebody_elses_work_is_not_undone(release, services, what):
    update(release)
    source = release.store.parent / "source"

    def interfere():
        if what == "local changes":
            (source / "src/nullion/part.py").write_text("VERSION = 'own work'\n")
        else:
            release.git("commit", "--allow-empty", "-m", "own work")
        return False

    services.starts = interfere
    assert update_restart.finish(release.plans[0]) == "restart_failed"
    assert services.restarts == 1 and what in services.said[-1] and "Not running: telegram" in services.said[-1]
    assert release.version() == ("own work" if what == "local changes" else "v1.1.0")


def test_an_unexpected_version_is_not_restarted(release, services):
    update(release)
    release.git("commit", "--allow-empty", "-m", "own work")
    assert update_restart.finish(release.plans[0]) == "restart_failed"
    assert services.restarts == 0 and "Another version than v1.1.0" in services.said[-1]


def test_a_web_app_started_by_hand_does_not_undo_the_update(release, services):
    services.managed, services.pids = False, {"web": 1}
    update(release)
    assert update_restart.finish(release.plans[0]) == "online"
    assert release.version() == "v1.1.0" and "started by hand" in services.said[-1]


def test_nothing_running_means_nothing_to_restart(release, services):
    services.pids = {}
    update(release)
    assert update_restart.finish(release.plans[0]) == "not_running" and release.version() == "v1.1.0"


def old_update(release, monkeypatch, *, rolled_back=False, rollback_ref=None):
    """What the updater up to v0.13.1 does: it holds the lock, runs the new migration and says nothing about a restart."""
    monkeypatch.delenv("NULLION_UPDATE_RESTARTS", raising=False)
    lock = updater.update_lock()
    assert lock.acquire()
    updater.snapshot(rollback_ref=rollback_ref)
    release.git("reset", "--hard", "v1.1.0")
    updater.run_post_update_migrations(checkpoint_path=release.store, install_dir=release.store.parent)
    if rolled_back:
        release.git("reset", "--hard", "v1.0.0")
    lock.release()


def test_an_older_updater_gets_the_restart_too(release, services, monkeypatch):
    old_update(release, monkeypatch)
    plan, = release.plans
    assert (plan["from"], plan["to"]) == ("v1.0.0", "v1.1.0")
    services.starts = lambda: release.version() == "v1.0.0"
    assert update_restart.finish(plan) == "restored" and release.version() == "v1.0.0"


def test_a_person_who_restarts_during_the_wait_gets_no_second_restart(release, services, monkeypatch):
    old_update(release, monkeypatch)
    monkeypatch.setattr(updater.time, "sleep",
                        lambda seconds: gateway_notifications.record_gateway_lifecycle_event("restarting", "by hand"))
    with scheduler.execution_lease(release.store, "report"):
        assert update_restart.finish(release.plans[0]) == ""
    assert services.restarts == 0 and services.said == []


@pytest.mark.parametrize("ahead", [False, True])
def test_an_older_updater_that_went_back_needs_no_restart(release, services, monkeypatch, ahead):
    if ahead:
        # From a changed copy, an older updater goes back to the release that it noted, not to the copy.
        release.git("commit", "--allow-empty", "-m", "own work")
    old_update(release, monkeypatch, rolled_back=True, rollback_ref="v1.0.0" if ahead else None)
    assert update_restart.finish(release.plans[0]) == "" and services.restarts == 0 and services.said == []


def test_the_current_updater_and_an_installer_start_no_second_restart(release, monkeypatch):
    monkeypatch.delenv("NULLION_UPDATE_RESTARTS", raising=False)
    updater.run_post_update_migrations(checkpoint_path=release.store, install_dir=release.store.parent)
    assert release.plans == []
    lock = updater.update_lock()
    assert lock.acquire()
    monkeypatch.setenv("NULLION_UPDATE_RESTARTS", "1")
    updater.run_post_update_migrations(checkpoint_path=release.store, install_dir=release.store.parent)
    lock.release()
    assert release.plans == []


def test_the_restart_process_leaves_the_unit_that_it_restarts(tmp_path, monkeypatch):
    calls, broken = [], False

    class Process:
        def __init__(self, command, **options):
            calls.append((command, options))

        def poll(self):
            return 1 if len(calls) == 1 or broken else None  # no scopes here

    monkeypatch.setenv("NULLION_INSTALL_DIR", str(tmp_path))
    monkeypatch.setenv("INVOCATION_ID", "unit")
    monkeypatch.setattr(update_restart.shutil, "which", lambda name: "/usr/bin/" + name)
    monkeypatch.setattr(update_restart.subprocess, "Popen", Process)
    update_restart.start({"to": "v1.1.0"})
    (scoped, options), (plain, _) = calls
    assert scoped[:3] == ["systemd-run", "--user", "--scope"] and scoped[5:] == plain
    assert plain[1:3] == ["-m", "nullion.update_restart"] and options["start_new_session"]
    broken = True
    with pytest.raises(OSError, match="did not start"):
        update_restart.start({"to": "v1.1.0"})


def test_a_restart_program_that_cannot_start_is_said(release, monkeypatch):
    def broken(plan):
        raise OSError("the program for the restart did not start")

    monkeypatch.setattr(update_restart, "start", broken)
    reply = operator_commands._update_app(SimpleNamespace(checkpoint=lambda: None, checkpoint_path=release.store))
    assert reply.startswith(update_text("unclear")) and "did not start" in reply


def test_a_second_update_is_told_that_one_runs(release):
    runtime = SimpleNamespace(checkpoint=lambda: None, checkpoint_path=release.store)
    lock = updater.update_lock()
    assert lock.acquire()
    assert operator_commands._update_app(runtime) == update_text("running")
    lock.release()
    # The restart of another update can still have the hold.
    assert scheduler.begin_update(release.store)
    assert operator_commands._update_app(runtime) == update_text("running")
    assert release.version() == "v1.0.0"


def test_a_request_during_the_installation_ends_before_the_restart(release, monkeypatch):
    from nullion.turn_dispatch_graph import AsyncTurnDispatchTracker, running_requests

    tracker, before, seen, asked = AsyncTurnDispatchTracker(), running_requests(), [], []
    monkeypatch.setattr(update_restart, "start", lambda plan: seen.append(running_requests() - before))

    async def ask():
        await tracker.register("web:1", "明日の天気は？", turn_id="question")
        await asyncio.sleep(0.3)
        seen.append("answered")
        await tracker.finish("web:1", "question")

    def look(progress):
        if progress.step == "apply" and not asked:
            asked.append(asyncio.ensure_future(ask()))

    async def scenario():
        await updater.run_update(checkpoint_path=release.store, emit=look)
        await asked[0]

    asyncio.run(scenario())
    assert seen == ["answered", 0]


@pytest.mark.parametrize("status,counts", [("ok", True), ("waiting", True), ("starting", False)])
def test_a_web_app_that_waits_for_its_key_came_up(monkeypatch, status, counts):
    import urllib.request

    monkeypatch.setattr(urllib.request, "urlopen",
                        lambda url, timeout: io.BytesIO(json.dumps({"status": status, "pid": 77}).encode()))
    assert update_restart._web_pid(1) == (77 if counts else None)


def test_the_closing_message_is_formatted_and_a_problem_goes_to_the_owner_only(release, monkeypatch):
    from nullion.config import load_settings

    sent = []
    settings = load_settings(env={"NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz",
                                  "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "42", "NULLION_TELEGRAM_CHAT_ENABLED": "true"})
    monkeypatch.setattr(gateway_notifications, "_telegram_chat_ids", lambda settings: ("42", "43"))
    monkeypatch.setattr(gateway_notifications.urllib.request, "urlopen",
                        lambda request, timeout: sent.append(request.data.decode()) or io.BytesIO())
    update_restart._say("online", partial(update_text, "done", latest="v1.1.0"), settings)
    assert [("chat_id=42" in data, "chat_id=43" in data) for data in sent] == [(True, False), (False, True)]
    assert "parse_mode=HTML" in sent[0] and "%2A%2A" not in sent[0]
    update_restart._say("restored", partial(update_text, "failed", current="v1.0.0"), settings)
    assert len(sent) == 3 and "chat_id=42" in sent[-1]
    shown = gateway_notifications.list_gateway_lifecycle_events()[0].text
    assert "back on v1.1.0" in shown and "**" not in shown and "](" not in shown
    sent.clear()
    update_restart._say("online", partial(update_text, "done", latest="v1.1.0"), settings, "Look at **this**.")
    assert ["Look+at" in data for data in sent] == [True, False]  # A member can do nothing with it.
    assert gateway_notifications.list_gateway_lifecycle_events()[-1].text.endswith(" · Look at this.")


def test_a_message_goes_to_the_bot_server_of_this_installation(monkeypatch):
    asked = []
    monkeypatch.setattr(gateway_notifications.urllib.request, "urlopen",
                        lambda request, timeout: asked.append(request.full_url) or io.BytesIO())
    monkeypatch.setenv("NULLION_TELEGRAM_BOT_API_BASE_URL", "http://127.0.0.1:8081/bot")
    gateway_notifications._send_telegram_message("token", "42", "back")
    assert asked == ["http://127.0.0.1:8081/bottoken/sendMessage"]


def other_apps(**env):
    from nullion.config import load_settings

    return load_settings(env={"NULLION_SLACK_ENABLED": "true", "NULLION_SLACK_BOT_TOKEN": "synthetic",
                              "NULLION_SLACK_OPERATOR_USER_ID": "U1", "NULLION_DISCORD_ENABLED": "true",
                              "NULLION_DISCORD_BOT_TOKEN": "synthetic", "NULLION_DISCORD_OPERATOR_USER_ID": "123", **env})


@pytest.fixture
def notices(monkeypatch):
    """What Slack and Discord would send, by app."""
    from nullion import discord_app, slack_app

    sent = []

    def send(app):
        async def notice(client, target, text):
            sent.append((app, target, text))
            return True
        return notice

    async def login(self, token):
        assert token == "synthetic"

    import discord
    monkeypatch.setattr(discord.Client, "login", login)
    monkeypatch.setattr(slack_app, "send_slack_update_notice", send("slack"))
    monkeypatch.setattr(discord_app, "send_discord_update_notice", send("discord"))
    monkeypatch.delenv("NULLION_DISCORD_OPERATOR_CHANNEL_ID", raising=False)
    return sent


def test_slack_and_discord_get_the_closing_message_too(release, notices, monkeypatch):
    settings, done = other_apps(), partial(update_text, "done", latest="v1.1.0")
    update_restart._say("online", done, settings, "A tip.")
    assert [notice[:2] for notice in notices] == [("slack", "U1"), ("discord", "user:123")]
    assert all("back on v1.1.0" in text and text.endswith("\n\nA tip.") for *_, text in notices)
    notices.clear()
    monkeypatch.setenv("NULLION_DISCORD_OPERATOR_CHANNEL_ID", "55")  # Others can read a channel.
    update_restart._say("online", done, settings, "A tip.")
    assert [("A tip." in text) for *_, text in notices] == [True, False] and notices[1][1] == "channel:55"
    notices.clear()
    update_restart._say("restart_failed", partial(update_text, "unclear"), settings)
    assert ["/nullion restart" in text for *_, text in notices] == [True, False] and "/restart" in notices[1][2]


def test_an_app_that_is_off_or_fails_changes_nothing_for_the_others(release, notices, monkeypatch):
    from nullion import slack_app

    async def broken(client, target, text):
        raise OSError("offline")

    monkeypatch.setattr(slack_app, "send_slack_update_notice", broken)
    done = partial(update_text, "done", latest="v1.1.0")
    update_restart._say("online", done, other_apps())
    assert [notice[0] for notice in notices] == ["discord"]
    update_restart._say("online", done, other_apps(NULLION_DISCORD_ENABLED="false", NULLION_SLACK_OPERATOR_USER_ID=""))
    assert len(notices) == 1
    assert len(gateway_notifications.list_gateway_lifecycle_events()) == 2


def test_slack_and_discord_code_is_loaded_before_the_old_files_come_back():
    """Afterwards the files are another version. A process of its own shows what is loaded late."""
    code = """
import asyncio, sys
from functools import partial
from types import SimpleNamespace
import discord
from nullion import discord_app, gateway_notifications, slack_app, update_restart
from nullion.config import load_settings
from tests.test_update_restart import other_apps
settings = other_apps()
gateway_notifications._load_notification_settings = lambda: settings
gateway_notifications.record_gateway_lifecycle_event = lambda *args: None
def last_step(plan, settings):
    before = set(sys.modules)
    update_restart._say("restored", partial(update_restart.update_text, "failed", current="v1.0.0", detail="[a](https://example.test) **b**"), settings)
    print("LATE", sorted(name for name in set(sys.modules) - before if name.startswith("nullion")))
    return "restored"
update_restart._finish = last_step
async def login(self, token): pass
discord.Client.login = login
sent = []
async def post(self, *, channel, text, **kwargs):
    sent.append(text)
    return {"ok": True}
from slack_sdk.web.async_client import AsyncWebClient
AsyncWebClient.chat_postMessage = post
async def write(channel, text, **kwargs): sent.append(text)
discord_app._send_discord_chunks_with_plain_fallback = write
discord.Client.get_user = lambda self, identity: SimpleNamespace(id=identity)
update_restart.finish({})
print("SENT", len(sent))
"""
    root = Path(__file__).resolve().parents[1]
    result = subprocess.run([sys.executable, "-c", code], cwd=root, capture_output=True, text=True, timeout=120,
                            env={**os.environ, "PYTHONPATH": f"{root / 'src'}:{root}"})
    assert "LATE []" in result.stdout and "SENT 2" in result.stdout, result.stdout + result.stderr


@pytest.mark.parametrize("chat_id,command", [("slack:U1", "/nullion update"), ("discord:123", "/update"), ("123", "/update")])
def test_the_reply_to_an_update_names_the_command_of_its_app(monkeypatch, chat_id, command):
    from nullion.users import messaging_target

    monkeypatch.setattr(operator_commands, "_run_update_flow",
                        lambda **kwargs: updater.UpdateResult(success=False, from_version="v1.0.0", busy=True))
    runtime = SimpleNamespace(checkpoint=lambda: None, checkpoint_path=None)
    reply = operator_commands.handle_operator_command(runtime, "/update", platform=messaging_target(chat_id)[0] or "telegram")
    assert f"Send {command} again" in reply
