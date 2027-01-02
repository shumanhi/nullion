"""Secrets of the settings file live in an encrypted file, and every reader and writer keeps working."""
import os
from pathlib import Path
import re
import subprocess
import sys

import pytest

from nullion import env_secrets
from nullion.admin_settings import write_env_updates
from nullion.config import _read_env_lines, load_env_file_into_environ, read_env_file_values
from nullion.live_model import SavedModelWatch

BEFORE = """# my note
NULLION_MODEL_PROVIDER="openai"
OPENAI_API_KEY="made-up-1"
NULLION_TELEGRAM_BOT_TOKEN="1:made-up $x"
NULLION_EMAIL_PASSWORD="made-up-ü"
NULLION_LOG_LEVEL=INFO
"""


@pytest.fixture
def env_file(tmp_path, monkeypatch):
    path = tmp_path / ".env"
    path.write_text(BEFORE, encoding="utf-8")
    path.chmod(0o600)
    monkeypatch.setenv("NULLION_ENV_FILE", str(path))
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    monkeypatch.delenv("NULLION_CREDENTIALS_KEY_PATH", raising=False)
    for name in ("OPENAI_API_KEY", "NULLION_OPENAI_API_KEY", "NULLION_TELEGRAM_BOT_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    return path


def _readable(path):
    return b"made-up" in path.read_bytes() + env_secrets.encrypted_file(path).read_bytes()


def test_an_older_installation_changes_only_on_request_and_back(env_file):
    values = read_env_file_values(env_file)
    write_env_updates(env_file, {"NULLION_SLACK_BOT_TOKEN": "made-up-slack"})
    assert "made-up-slack" in env_file.read_text() and not env_secrets.in_use(env_file)
    values["NULLION_SLACK_BOT_TOKEN"] = "made-up-slack"

    assert env_secrets.move_secrets(env_file) == 4 and not env_secrets.in_use(env_file)
    env_secrets.move_secrets(env_file, apply=True)
    assert not _readable(env_file) and "# my note" in env_file.read_text()
    assert read_env_file_values(env_file) == values

    env_secrets.move_secrets(env_file, undo=True, apply=True)
    assert not env_secrets.in_use(env_file) and _read_env_lines(env_file) == values


def test_saving_clearing_and_a_line_written_by_hand(env_file, monkeypatch):
    env_secrets.move_secrets(env_file, apply=True)
    write_env_updates(env_file, {"OPENAI_API_KEY": "made-up-2", "NULLION_LOG_LEVEL": "DEBUG"})
    values = read_env_file_values(env_file)
    assert values["OPENAI_API_KEY"] == "made-up-2" and values["NULLION_LOG_LEVEL"] == "DEBUG"
    assert not _readable(env_file)

    # A service file loads the empty line before Nullion reads the settings.
    write_env_updates(env_file, {"NULLION_TELEGRAM_BOT_TOKEN": ""})
    assert read_env_file_values(env_file)["NULLION_TELEGRAM_BOT_TOKEN"] == ""
    write_env_updates(env_file, {"NULLION_TELEGRAM_BOT_TOKEN": "2:made-up"})
    monkeypatch.setenv("NULLION_TELEGRAM_BOT_TOKEN", "")
    load_env_file_into_environ(env_file)
    assert os.environ["NULLION_TELEGRAM_BOT_TOKEN"] == "2:made-up"

    with env_file.open("a") as settings:
        settings.write("OPENAI_API_KEY=by-hand\n")
    assert read_env_file_values(env_file)["OPENAI_API_KEY"] == "by-hand"


def test_a_running_process_notices_a_key_that_another_one_saved(env_file, monkeypatch):
    env_secrets.move_secrets(env_file, apply=True)
    monkeypatch.setenv("OPENAI_API_KEY", "made-up-1")
    watch = SavedModelWatch()
    assert not watch.changed()
    subprocess.run([sys.executable, "-c", "import sys; from pathlib import Path; "
                    "from nullion.admin_settings import write_env_updates as save; "
                    "save(Path(sys.argv[1]), {'OPENAI_API_KEY': 'made-up-3'})", str(env_file)], check=True)
    assert watch.changed() and os.environ["OPENAI_API_KEY"] == "made-up-3"
    assert not _readable(env_file)


def test_a_missing_key_neither_stops_the_start_nor_loses_the_secrets(env_file):
    env_secrets.move_secrets(env_file, apply=True)
    encrypted = env_secrets.encrypted_file(env_file)
    saved, settings = encrypted.read_bytes(), env_file.read_bytes()
    env_file.with_name("credentials.key").unlink()
    assert read_env_file_values(env_file)["NULLION_LOG_LEVEL"] == "INFO"
    for change in (lambda: write_env_updates(env_file, {"OPENAI_API_KEY": "new"}),
                   lambda: env_secrets.move_secrets(env_file, undo=True, apply=True)):
        with pytest.raises(env_secrets.SecretsUnavailable):
            change()
    assert encrypted.read_bytes() == saved and env_file.read_bytes() == settings


def test_a_linked_settings_file_and_a_connector_key(env_file, tmp_path):
    folder = tmp_path / "elsewhere"
    folder.mkdir()
    link = folder / ".env"
    link.symlink_to(env_file)
    write_env_updates(link, {"NANGO_SECRET_KEY": "made-up-nango"})
    env_secrets.move_secrets(link, apply=True)
    assert link.is_symlink() and [path.name for path in folder.iterdir()] == [".env"]
    assert not _readable(env_file)
    assert read_env_file_values(link)["NANGO_SECRET_KEY"] == "made-up-nango"


def test_a_running_process_keeps_its_keys_when_they_cannot_be_opened(env_file, monkeypatch):
    env_secrets.move_secrets(env_file, apply=True)
    monkeypatch.setenv("OPENAI_API_KEY", "made-up-1")
    watch = SavedModelWatch()
    key = env_file.with_name("credentials.key")
    saved = key.read_bytes()
    write_env_updates(env_file, {"OPENAI_API_KEY": "made-up-4"})
    key.unlink()
    assert not watch.changed() and os.environ["OPENAI_API_KEY"] == "made-up-1"
    key.write_bytes(saved)
    key.chmod(0o600)
    watch._read_again_at = 0.0  # A minute later.
    assert watch.changed() and os.environ["OPENAI_API_KEY"] == "made-up-4"


def test_a_new_key_is_never_made_while_only_the_settings_need_the_old_one(env_file):
    from nullion.credential_store import _cipher_for
    from nullion.secure_storage import KeyStorageError

    env_secrets.move_secrets(env_file, apply=True)
    key = env_file.with_name("credentials.key")
    key.unlink()
    with pytest.raises(KeyStorageError):
        _cipher_for(env_file.with_name("runtime.db"))
    assert not key.exists()


def test_replacing_a_lost_key_keeps_the_old_file_and_allows_saving_again(env_file, monkeypatch):
    from nullion.secure_storage import replace_lost_key

    monkeypatch.setenv("NULLION_HOME", str(env_file.parent))
    env_secrets.move_secrets(env_file, apply=True)
    old = env_secrets.encrypted_file(env_file).read_bytes()
    env_file.with_name("credentials.key").unlink()
    replace_lost_key("credentials")
    write_env_updates(env_file, {"OPENAI_API_KEY": "made-up-5"})
    assert read_env_file_values(env_file)["OPENAI_API_KEY"] == "made-up-5" and not _readable(env_file)
    assert [path.read_bytes() for path in env_file.parent.glob(".env.encrypted.unreadable-*")] == [old]


def test_an_installation_can_stop_at_any_point(env_file):
    write_env_updates(env_file, {"NULLION_MY_CONNECTOR_TOKEN": "made-up-mine"})
    env_secrets.move_secrets(env_file, apply=True)
    values = read_env_file_values(env_file)
    env_secrets.move_secrets(env_file, undo=True, apply=True, keep=True)
    assert env_secrets.load_secrets(env_file)["OPENAI_API_KEY"] == "made-up-1"  # Still whole.
    assert _read_env_lines(env_file) == values

    # The installer writes its own file, without a chat token this time, and does not know the connector's.
    env_file.write_text('OPENAI_API_KEY="made-up-6"\n')
    env_secrets.move_secrets(env_file, apply=True, installed=True)
    saved = env_secrets.load_secrets(env_file)
    assert saved["OPENAI_API_KEY"] == "made-up-6" and saved["NULLION_MY_CONNECTOR_TOKEN"] == "made-up-mine"
    assert "NULLION_TELEGRAM_BOT_TOKEN" not in saved and not _readable(env_file)


def test_older_copies_with_secrets_are_named_and_kept(env_file):
    copy = env_file.with_name(".env.backup")
    copy.write_bytes(env_file.read_bytes())
    copy.chmod(0o644)
    env_file.with_name(".env.example").write_text("OPENAI_API_KEY=\n")
    env_secrets.move_secrets(env_file, apply=True)
    assert env_secrets.readable_copies(env_file) == [copy] and copy.read_text(encoding="utf-8") == BEFORE


@pytest.mark.parametrize("older", [True, False])
def test_going_back_to_an_older_version_returns_the_secrets_first(env_file, monkeypatch, older):
    from nullion import updater

    env_secrets.move_secrets(env_file, apply=True)
    monkeypatch.setattr(updater, "_git", lambda *arguments, **_: (1 if older else 0, ""))
    monkeypatch.setattr(updater, "_default_env_path", lambda: env_file)
    updater._return_secrets_for("abc")
    assert env_secrets.in_use(env_file) is not older
    assert ("made-up-1" in env_file.read_text()) is older


ROOT = Path(__file__).parents[1]


def test_installers_lend_the_secrets_before_their_questions():
    installer = (ROOT / "install.sh").read_text(encoding="utf-8")
    assert installer.index("\nlend_env_secrets\n") < installer.index('EXISTING_TELEGRAM_TOKEN="$(env_value')
    assert installer.index("\nfinalize_runtime_database\n") < installer.index("\nencrypt_env_secrets\n")
    windows = (ROOT / "install.ps1").read_text(encoding="utf-8")
    assert windows.index('Move-EnvSecrets @("--undo", "--keep")') < windows.index("$ExistingTelegramToken = Get-EnvValue")
    assert windows.index("\nInvoke-NullionRuntimeFinalization") < windows.index("\nProtect-EnvSecrets\n")


def test_the_names_an_installer_writes_are_known():
    written = set(re.findall(r'echo "([A-Z0-9_]+)=', (ROOT / "install.sh").read_text(encoding="utf-8")))
    written |= set(re.findall(r'\$envLines \+= "([A-Z0-9_]+)=', (ROOT / "install.ps1").read_text(encoding="utf-8")))
    secrets = {name for name in written if env_secrets.is_secret(name)}
    assert secrets and secrets <= env_secrets.INSTALLER_SECRETS


def test_web_loads_the_readable_settings_without_asking_for_the_key(env_file, monkeypatch):
    env_secrets.move_secrets(env_file, apply=True)
    monkeypatch.delenv("NULLION_LOG_LEVEL", raising=False)
    monkeypatch.setattr(env_secrets, "_cipher", lambda path: pytest.fail("asked for the key"))
    load_env_file_into_environ(env_file, secrets=False)
    assert os.environ["NULLION_LOG_LEVEL"] == "INFO" and "OPENAI_API_KEY" not in os.environ


def test_a_chat_service_keeps_its_token_until_the_secrets_can_be_read_again(env_file, monkeypatch):
    from types import SimpleNamespace

    from nullion import telegram_app
    from nullion.config import load_settings

    env_secrets.move_secrets(env_file, apply=True)
    load_env_file_into_environ(env_file)
    clock = [1000.0]
    monkeypatch.setattr(telegram_app, "time", SimpleNamespace(monotonic=lambda: clock[0], time=lambda: clock[0]))
    monkeypatch.setattr(telegram_app, "_build_chat_model_client", lambda *_, **__: None)
    runtime = SimpleNamespace(checkpoint_path=env_file.with_name("runtime.db"), active_tool_registry=None)
    service = telegram_app.ChatOperatorService(runtime, "1:made-up $x", None, load_settings(env_path=env_file))
    key = env_file.with_name("credentials.key")
    key.rename(key.with_suffix(".away"))
    env_file.write_text(env_file.read_text() + "NULLION_TELEGRAM_OPERATOR_CHAT_ID=77\n")

    assert not service.refresh_live_configuration()
    assert service.bot_token == "1:made-up $x" and service.operator_chat_id is None
    key.with_suffix(".away").rename(key)
    assert not service.refresh_live_configuration()  # Not asked again with every message.
    clock[0] += 61
    assert service.refresh_live_configuration()
    assert service.bot_token == "1:made-up $x" and service.operator_chat_id == "77"


def test_a_restart_includes_chat_services_whose_tokens_cannot_be_read(env_file, monkeypatch):
    from nullion.service_control import _chat_service_configured_from_env as configured

    for name in ("NULLION_SLACK_BOT_TOKEN", "NULLION_SLACK_APP_TOKEN", "NULLION_DISCORD_BOT_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("NULLION_TELEGRAM_OPERATOR_CHAT_ID", "77")
    monkeypatch.setenv("NULLION_SLACK_ENABLED", "true")
    monkeypatch.setenv("NULLION_DISCORD_ENABLED", "false")
    env_secrets.move_secrets(env_file, apply=True)
    assert configured("slack") == (False, "Needs tokens")
    env_file.with_name("credentials.key").unlink()
    assert configured("telegram")[0] and configured("slack")[0]
    assert configured("discord") == (False, "Disabled")
    monkeypatch.delenv("NULLION_TELEGRAM_OPERATOR_CHAT_ID")
    assert not configured("telegram")[0]


def test_a_rollback_stops_when_the_secrets_cannot_be_written_back(env_file, monkeypatch, tmp_path, caplog):
    from nullion import updater

    env_secrets.move_secrets(env_file, apply=True)
    before = env_file.read_bytes()
    env_file.with_name("credentials.key").unlink()
    snapshot = tmp_path / "snapshot"
    snapshot.mkdir()
    (snapshot / "git_commit.txt").write_text("a" * 40)
    calls = []
    monkeypatch.setattr(updater, "_git", lambda *a, **_: calls.append(a[0]) or (1 if a[0] == "cat-file" else 0, "a" * 40))
    monkeypatch.setattr(updater, "_default_env_path", lambda: env_file)
    assert updater.rollback(snapshot) is False
    assert "reset" not in calls and "older version could not read" in caplog.text
    assert env_file.read_bytes() == before and env_secrets.in_use(env_file)


def test_an_older_installation_is_asked_before_its_secrets_move():
    root = Path(__file__).resolve().parents[1]
    shell, windows = (root / "install.sh").read_text(), (root / "install.ps1").read_text(encoding="utf-8")
    script = shell[shell.index("ENV_SECRETS_LENT=false"):shell.index("save_connector_connections() {")]
    script = script[:script.index("person_can_answer() {")] + script[script.index("encrypt_env_secrets() {"):]
    harness = f"""set -euo pipefail
NULLION_ENV_FILE="$1/.env"; VENV_DIR="$1"
print_err() {{ echo "ERR $*"; }}; print_info() {{ echo "$*"; }}; quietly() {{ "$@"; }}
{script}
person_can_answer() {{ [[ "$ANSWER" != nobody ]]; }}; confirm() {{ [[ "$ANSWER" == yes ]]; }}
lend_env_secrets
encrypt_env_secrets
"""
    import tempfile

    for answer, moved in (("nobody", False), ("no", False), ("yes", True)):
        with tempfile.TemporaryDirectory() as folder:
            home = Path(folder)
            (home / "bin").mkdir()
            (home / "bin" / "python").symlink_to(sys.executable)
            (home / ".env").write_text(BEFORE, encoding="utf-8")
            (home / ".env").chmod(0o600)
            environment = {**os.environ, "NULLION_KEY_STORAGE": "local", "PYTHONPATH": str(root / "src"), "ANSWER": answer}
            result = subprocess.run(["bash", "-c", harness, "bash", folder], env=environment, capture_output=True, text=True)
            assert result.returncode == 0, result.stderr
            assert "OPENAI_API_KEY" in result.stdout and "--undo" in result.stdout and "made-up" not in result.stdout
            assert env_secrets.in_use(home / ".env") is moved
            assert ("made-up-1" in (home / ".env").read_text(encoding="utf-8")) is not moved
    asked = windows[windows.index("function Protect-EnvSecrets"):windows.index("function Save-ConnectorConnections")]
    assert asked.index("--undo") < asked.index("Confirm-Prompt") < asked.index('"--move"')


@pytest.mark.parametrize("key_available", [True, False])
def test_a_checkout_ahead_of_the_release_returns_the_secrets_before_it_goes_back(env_file, monkeypatch, key_available):
    import asyncio
    from types import SimpleNamespace

    from nullion import updater

    env_secrets.move_secrets(env_file, apply=True)
    if not key_available:
        env_file.with_name("credentials.key").unlink()
    readable = []

    def git(*arguments, **_):
        if arguments[0] == "reset":
            readable.append("made-up-1" in env_file.read_text())
            return 1, "stop here"
        return (1 if arguments[0] == "cat-file" else 0), ""

    monkeypatch.setattr(updater, "_git", git)
    monkeypatch.setattr(updater, "_default_env_path", lambda: env_file)
    monkeypatch.setattr(updater, "rollback", lambda snap: True)
    state = {"target": SimpleNamespace(ref="v0.13.0"), "steps": []}
    result = asyncio.run(updater._update_apply_node(state))["result"]
    assert not result.success and readable == ([True] if key_available else [])


def test_a_failed_update_says_when_the_secrets_are_readable_again(env_file, monkeypatch):
    import asyncio
    from types import SimpleNamespace

    from nullion import updater

    env_secrets.move_secrets(env_file, apply=True)
    monkeypatch.setattr(updater, "_default_env_path", lambda: env_file)

    async def run(state, config):
        env_secrets.move_secrets(env_file, undo=True, apply=True)
        return {"result": updater.UpdateResult(success=False, error="git reset failed: stop")}

    monkeypatch.setattr(updater, "_compiled_update_workflow_graph", lambda: SimpleNamespace(ainvoke=run))
    seen = []
    options = dict(emit=seen.append, web_port=1, ignore_check_failures=False, env_path=None, checkpoint_path=None,
                   update_channel="release")
    result = asyncio.run(updater._run_update_locked(**options))
    assert "readable in the settings file again" in result.error and "--move" in seen[-1].message
    assert "readable" not in asyncio.run(updater._run_update_locked(**options)).error  # They already were.


@pytest.mark.parametrize("key_available", [True, False])
def test_the_windows_repair_returns_the_secrets_before_its_reset(env_file, monkeypatch, tmp_path, key_available):
    from nullion import cli, updater

    env_secrets.move_secrets(env_file, apply=True)
    if not key_available:
        env_file.with_name("credentials.key").unlink()
    readable, asked = [], []
    monkeypatch.setattr(updater, "_default_env_path", lambda: env_file)
    monkeypatch.setattr(updater, "_git", lambda *_, cwd=None: asked.append(cwd) or (1, ""))

    def run(command, **_):
        if command[0] == "git":
            readable.append("made-up-1" in env_file.read_text())
        return subprocess.CompletedProcess(command, 44, stdout="", stderr="")  # The key storage has no such key.

    monkeypatch.setattr(cli.subprocess, "run", run)
    options = dict(ref="v0.13.0", fetch=False)
    assert "Would reset" in cli._reset_windows_repair_source(tmp_path, **options, dry_run=True)[-1]
    assert env_secrets.in_use(env_file) and not asked
    if key_available:
        actions = cli._reset_windows_repair_source(tmp_path, **options, dry_run=False)
        assert readable == [True] and asked == [tmp_path] and "Wrote keys" in actions[0]
    else:
        with pytest.raises(SystemExit, match="not reset"):
            cli._reset_windows_repair_source(tmp_path, **options, dry_run=False)
        assert readable == []


def test_a_key_path_that_is_only_in_the_settings_file_is_used_for_its_secrets(env_file, tmp_path):
    key = tmp_path / "keys" / "mine.key"
    key.parent.mkdir()
    env_file.write_text(BEFORE + f"NULLION_CREDENTIALS_KEY_PATH={key}\n", encoding="utf-8")
    env_secrets.move_secrets(env_file, apply=True)
    assert key.exists() and not env_file.with_name("credentials.key").exists()
    assert read_env_file_values(env_file)["OPENAI_API_KEY"] == "made-up-1"


def test_home_and_port_are_known_without_the_key_storage(env_file, monkeypatch):
    from nullion import cli

    env_file.write_text(BEFORE + f"NULLION_WEB_PORT=8799\nNULLION_HOME={env_file.parent}\n", encoding="utf-8")
    env_secrets.move_secrets(env_file, apply=True)
    monkeypatch.setattr(env_secrets, "load_secrets", lambda path: pytest.fail("asked for the key"))
    assert cli._default_web_port() == 8799 and cli._active_nullion_home() == env_file.parent


@pytest.mark.parametrize("encrypted", [False, True, "line removed later", "file not readable later"])
@pytest.mark.parametrize("backend_kind", ["subprocess", "launcher"])
def test_a_shell_command_does_not_get_the_keys_of_nullions_settings(env_file, monkeypatch, tmp_path, encrypted, backend_kind):
    from nullion import connections
    from nullion.connections import ConnectionRegistry, ProviderConnection
    from nullion.tools import (
        SandboxLauncherTerminalExecutorBackend, SubprocessTerminalExecutorBackend, TerminalExecutionPolicy,
    )

    with env_file.open("a", encoding="utf-8") as file:
        file.write('MATON_API_KEY="made-up-gateway"\nSHOP_TOKEN="made-up-shop"\n')
    if encrypted is True:
        env_secrets.move_secrets(env_file, apply=True)
    for name in read_env_file_values(env_file):
        monkeypatch.setenv(name, "")  # Put back after the test.
    monkeypatch.setattr(env_secrets, "_loaded", set())
    load_env_file_into_environ(env_file, override=True)
    if encrypted == "line removed later":
        env_file.write_text("")
    elif encrypted == "file not readable later":
        env_file.chmod(0o644)  # Nullion does not read a settings file that others can open.
    monkeypatch.setenv("MEIN_ZUGANG", "made-up-ref")
    monkeypatch.setenv("GH_TOKEN", "person-own")
    monkeypatch.setattr(connections, "load_connection_registry", lambda: ConnectionRegistry(connections=[
        ProviderConnection(connection_id="c", workspace_id="w", provider_id="mein_dienst", display_name="Dienst",
                           credential_ref="env:MEIN_ZUGANG")]))
    if backend_kind == "launcher":
        launcher = tmp_path / "launcher.py"
        launcher.write_text("import subprocess, sys; subprocess.run(sys.argv[-1], shell=True)")
        backend = SandboxLauncherTerminalExecutorBackend(launcher_command=sys.executable, launcher_args=[str(launcher)])
    else:
        backend = SubprocessTerminalExecutorBackend()
    result = backend.run("env", cwd=str(tmp_path), timeout=20, policy=TerminalExecutionPolicy(None, ()), shell="sh")
    assert "NULLION_LOG_LEVEL=INFO" in result.stdout and "GH_TOKEN=person-own" in result.stdout
    assert "made-up" not in result.stdout
    # Nullion itself still has them.
    assert os.environ["MATON_API_KEY"] == "made-up-gateway" and os.environ["SHOP_TOKEN"] == "made-up-shop"


@pytest.mark.parametrize("name, secret", [
    ("AWS_SECRET_ACCESS_KEY", True), ("GITHUB_APP_PRIVATE_KEY", True), ("SIGNING_PASSPHRASE", True),
    ("AWS_ACCESS_KEY_ID", False), ("NULLION_KEY_STORAGE", False)])
def test_a_setting_is_a_key_by_its_name(name, secret):
    assert env_secrets.is_secret(name) is secret
