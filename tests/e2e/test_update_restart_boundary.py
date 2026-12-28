"""A real update of a real server: files wait for a running job, then the server restarts by itself."""
import asyncio
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
from types import SimpleNamespace
import urllib.request

import pytest

from tests.test_update_restart import release  # noqa: F401

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E")

# Only pip, the migration and the start check of the new version stand in. They would need a second installation.
_STAND_INS = """
import sys
if any(arg.endswith("web_app") or arg.endswith("web_app.py") or arg == "-m" for arg in sys.orig_argv):
    from types import SimpleNamespace
    from nullion import updater
    updater._install_updated_dependencies = lambda src: SimpleNamespace(returncode=0, stderr="")
    updater._verify_pdf_runtime_dependencies = lambda: None
    updater._install_playwright_chromium = lambda: None
    updater.fresh_post_update_migrations = lambda **kwargs: {}
    updater.fresh_health_check = lambda **kwargs: True
"""


def health(base):
    try:
        with urllib.request.urlopen(base + "/api/health", timeout=2) as reply:
            return json.loads(reply.read())
    except OSError:
        return {}


def wait_for(check, seconds=60):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if found := check():
            return found
        time.sleep(0.1)
    raise AssertionError("Nothing happened in time")


def test_the_update_panel_waits_for_a_job_and_comes_back_with_a_new_process(release, tmp_path):  # noqa: F811
    from nullion import cron_scheduler_state as scheduler
    from playwright.sync_api import expect
    from test_web_surface_contracts import _free_port, _open_page

    hooks = tmp_path / "hooks"
    hooks.mkdir()
    (hooks / "sitecustomize.py").write_text(_STAND_INS)
    store, port = tmp_path / "server.db", _free_port()
    base = f"http://127.0.0.1:{port}"
    env = {**os.environ, "HOME": str(tmp_path), "NULLION_ENV_FILE": str(tmp_path / ".env"), "NULLION_CHECKPOINT_PATH": str(store),
           "NULLION_CHAT_STARTUP_WARMUP": "0", "PYTHONPATH": f"{hooks}:{os.environ.get('PYTHONPATH', '')}"}
    (tmp_path / ".env").touch(mode=0o600)
    browser = playwright = None
    with (tmp_path / "server.log").open("w") as log:
        server = subprocess.Popen([sys.executable, "-m", "nullion.web_app", "--port", str(port), "--checkpoint", str(store)],
                                  env=env, stdout=log, stderr=log)
        pids = {server.pid}
        try:
            old = wait_for(lambda: health(base).get("pid"), 90)
            pids.add(old)
            playwright, browser, page, _ = _open_page(base)
            with scheduler.execution_lease(store, "report") as started:
                assert started
                page.evaluate("openUpdate()")
                page.get_by_role("button", name="Check for updates", exact=True).click()
                expect(page.locator("#update-log")).to_contain_text("Waiting for 1 scheduled task", timeout=30000)
                assert scheduler.update_running(store) and release.version() == "v1.0.0"
            expect(page.locator("#update-done-msg")).to_contain_text("restarts by itself", timeout=30000)
            assert release.version() == "v1.1.0"
            new = wait_for(lambda: (pid := health(base).get("pid")) != old and pid)
            pids.add(new)
            # The page reloads on its own, and jobs can start in the new process.
            expect(page.locator("#update-overlay")).to_be_hidden(timeout=30000)
            server.wait(20)  # A service manager collects the ended process. Here the test does.
            said = lambda: [event["text"] for event in json.loads((tmp_path / "gateway-events.json").read_text())]
            wait_for(lambda: "back on" in said()[-1])
            wait_for(lambda: not scheduler.update_running(store))
            with scheduler.execution_lease(store, "report") as started:
                assert started
            assert "back on v1.1.0" in said()[-1]
        except BaseException:
            print((tmp_path / "install/logs/update-restart.log").read_text()[-4000:])
            print((tmp_path / "server.log").read_text()[-4000:])
            raise
        finally:
            if browser:
                browser.close()
                playwright.stop()
            pids.add(health(base).get("pid"))
            for pid in pids - {None}:
                try:
                    os.kill(pid, 9)
                except ProcessLookupError:
                    pass
            server.wait(10)


def test_a_telegram_update_restarts_once_even_if_the_message_comes_again(release, tmp_path, monkeypatch):  # noqa: F811
    from nullion import telegram_app, update_restart
    from nullion.config import load_settings
    from nullion.runtime import bootstrap_persistent_runtime

    settings = load_settings(env={"NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz",
                                  "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "42", "NULLION_TELEGRAM_CHAT_ENABLED": "true"})
    store = tmp_path / "telegram.db"
    replies, restarts = [], []

    def restart(plan):
        # The service manager can end Telegram here, so its next process must know the message already.
        assert bootstrap_persistent_runtime(store).store.has_conversation_ingress_id("telegram:42", "telegram-update:9")
        restarts.append(plan["to"])

    async def deliver(message, reply, **kwargs):
        replies.append(reply)

    monkeypatch.setattr(update_restart, "start", restart)
    monkeypatch.setattr(telegram_app, "_deliver_reply", deliver)

    async def reply_text(text, **kwargs):
        async def nothing(*args, **kwargs):
            return True
        return SimpleNamespace(message_id=11, edit_text=nothing, delete=nothing)

    message = SimpleNamespace(text="/update", caption=None, message_id=9, chat_id=42, chat=SimpleNamespace(id=42),
                              from_user=SimpleNamespace(id=42), reply_text=reply_text)
    for _process in range(2):
        service = telegram_app.ChatOperatorService(runtime=bootstrap_persistent_runtime(store), settings=settings,
                                                   bot_token=settings.telegram.bot_token, operator_chat_id="42")
        asyncio.run(service.on_message(SimpleNamespace(update_id=9, message=message), SimpleNamespace(bot=None)))
    assert restarts == ["v1.1.0"] and len(replies) == 1
    assert "Installing v1.1.0" in replies[0] and "restarts by itself" in replies[0]


def test_the_restart_process_outlives_the_whole_group_of_its_starter(tmp_path):
    """launchd ends the process group of a job. The real process has to go on and write its log."""
    import signal

    code = ("import time; from nullion import update_restart; "
            "update_restart.start({'port': 1, 'commit': 'x', 'checkpoint': None}); time.sleep(60)")
    env = {**os.environ, "HOME": str(tmp_path), "NULLION_HOME": str(tmp_path), "NULLION_INSTALL_DIR": str(tmp_path / "install"),
           "NULLION_ENV_FILE": str(tmp_path / ".env"), "NULLION_SRC_DIR": str(tmp_path)}
    env.pop("INVOCATION_ID", None)
    (tmp_path / ".env").touch(mode=0o600)
    starter = subprocess.Popen([sys.executable, "-c", code], env=env, start_new_session=True)
    log = tmp_path / "install/logs/update-restart.log"
    wait_for(log.exists)
    os.killpg(starter.pid, signal.SIGKILL)
    starter.wait(10)
    wait_for(lambda: "Finished: restart_failed" in log.read_text())
