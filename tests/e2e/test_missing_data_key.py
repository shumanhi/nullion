"""A missing or unreachable key must never cost saved memory, chats or sign-ins."""
from __future__ import annotations

import json
import socket
import sqlite3
import threading
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from cryptography.fernet import Fernet
from fastapi.testclient import TestClient
import pytest

from nullion import model_clients, secure_storage
from nullion.chat_store import ChatStore
from nullion.config import load_settings
from nullion.credential_store import (
    CredentialsUnreadable, load_encrypted_credentials, save_encrypted_credentials, update_credentials,
)
from nullion.memory import memory_entries_for_owner, remember_text_fact
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolRegistry
from nullion import web_app
from nullion.entrypoint_guard import start_when_keys_open, wait_for_saved_keys
from nullion.web_app import create_app


@pytest.fixture
def home(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / ".env"))
    monkeypatch.setenv("NULLION_CHECKPOINT_PATH", str(tmp_path / "runtime.db"))
    # Nothing in the system's own key storage, on any computer.
    monkeypatch.setattr(secure_storage, "_keychain_get", lambda **_: None)
    monkeypatch.setattr(secure_storage, "_system_key_get", lambda **_: None)
    return tmp_path


def _rows(path, table):
    with sqlite3.connect(path) as conn:
        return conn.execute(f"SELECT * FROM {table}").fetchall()


def test_nothing_is_lost_while_a_key_is_missing(home):
    database = home / "runtime.db"
    runtime = bootstrap_persistent_runtime(database)
    remember_text_fact(runtime.store, owner="workspace:alpha", key="color", value="teal", source="structured")
    runtime.checkpoint(force=True)
    save_encrypted_credentials({"provider": "openai", "api_key": "made-up"}, db_path=database)
    chats = ChatStore(home / "chat_history.db", key_path=home / "chat_history.key")
    chats.save_message("web:one", "user", "hello")
    before = _rows(database, "memory"), _rows(database, "encrypted_credentials"), _rows(chats._path, "messages")

    names = "memory.key", "credentials.key", "chat_history.key"
    for name in names:
        (home / name).rename(home / f"{name}.away")
    with pytest.raises(secure_storage.KeyStorageError):
        bootstrap_persistent_runtime(database)
    with pytest.raises(secure_storage.KeyStorageError):
        load_encrypted_credentials(db_path=database)
    with pytest.raises(secure_storage.KeyStorageError):
        ChatStore(home / "chat_history.db", key_path=home / "chat_history.key")
    assert not any((home / name).exists() for name in names)
    assert before == (_rows(database, "memory"), _rows(database, "encrypted_credentials"), _rows(chats._path, "messages"))

    for name in names:
        (home / f"{name}.away").rename(home / name)
    restored = bootstrap_persistent_runtime(database)
    assert [entry.value for entry in memory_entries_for_owner(
        restored.store, "workspace:alpha", checkpoint_path=database)] == ["teal"]
    assert load_encrypted_credentials(db_path=database)["api_key"] == "made-up"
    assert ChatStore(home / "chat_history.db", key_path=home / "chat_history.key"
                     ).load_messages("web:one")[0]["text"] == "hello"


def test_a_key_that_is_lost_for_good_can_be_replaced(home):
    database = home / "runtime.db"
    save_encrypted_credentials({"provider": "openai", "api_key": "old"}, db_path=database)
    assert secure_storage.main(["--replace-lost-key", "memory"]) == 0
    with pytest.raises(SystemExit):
        secure_storage.main(["--replace-lost-key", "credentials"])  # Not lost.

    (home / "credentials.key").unlink()
    assert secure_storage.main(["--replace-lost-key", "credentials"]) == 0

    assert load_encrypted_credentials(db_path=database) is None
    assert len(_rows(database, "encrypted_credentials")) == 1
    save_encrypted_credentials({"provider": "openai", "api_key": "new"}, db_path=database)
    assert load_encrypted_credentials(db_path=database)["api_key"] == "new"


SIGN_IN = {"provider": "codex", "model": "m", "refresh_token": "once", "keys": {"codex": "made-up"}}


def _use_another_key(home):
    (home / "credentials.key").write_bytes(Fernet.generate_key())


def test_a_row_that_does_not_open_is_never_overwritten(home):
    database = home / "runtime.db"
    save_encrypted_credentials(SIGN_IN, db_path=database)
    [(_, old, _)] = _rows(database, "encrypted_credentials")
    _use_another_key(home)

    with pytest.raises(CredentialsUnreadable):
        update_credentials(home / "credentials.json", lambda saved: saved.update(model="other"))
    model_clients._persist_codex_oauth_tokens("renewed", "next")
    assert [row[1] for row in _rows(database, "encrypted_credentials")] == [old]

    save_encrypted_credentials({"provider": "openai"}, db_path=database)  # A new sign-in.
    assert load_encrypted_credentials(db_path=database) == {"provider": "openai"}
    assert old in [row[1] for row in _rows(database, "encrypted_credentials")]


@pytest.mark.parametrize("lose", [_use_another_key, lambda home: (home / "credentials.key").unlink()])
@pytest.mark.parametrize("named", [None, "codex"])
def test_an_unreadable_sign_in_is_not_renewed_and_no_paid_key_takes_over(home, monkeypatch, lose, named):
    save_encrypted_credentials(SIGN_IN, db_path=home / "runtime.db")
    for name in ("NULLION_OPENAI_API_KEY", "NULLION_MODEL_PROVIDER"):
        monkeypatch.delenv(name, raising=False)
    if named:
        monkeypatch.setenv("NULLION_MODEL_PROVIDER", named)
    monkeypatch.setenv("NULLION_MODEL", "m")
    monkeypatch.setenv("OPENAI_API_KEY", "sk-made-up")
    monkeypatch.setenv("NULLION_CODEX_REFRESH_TOKEN", "once")
    monkeypatch.setattr(model_clients, "_refresh_codex_access_token", lambda token: pytest.fail("renewed"))
    monkeypatch.setattr(model_clients, "_load_codex_auth_json_tokens", lambda: None)
    lose(home)

    with pytest.raises(model_clients.ModelClientConfigurationError):
        model_clients.build_model_client_from_settings(load_settings())


def test_settings_page_reports_the_missing_key_and_saves_nothing(home):
    database = home / "runtime.db"
    runtime = bootstrap_persistent_runtime(database)
    save_encrypted_credentials(SIGN_IN, db_path=database)
    before = _rows(database, "encrypted_credentials")
    (home / "credentials.key").unlink()

    with TestClient(create_app(runtime, orchestrator=None, registry=ToolRegistry())) as client:
        answer = client.post("/api/config", json={"model_name": "other", "model": "other"})

    assert answer.status_code >= 500 and "credentials.key" in answer.json()["error"]
    assert _rows(database, "encrypted_credentials") == before


def _lock_keychain(home, monkeypatch):
    """Move the keys of this home into a made-up Keychain that refuses access until `open` is set."""
    # Without saved memory or a sign-in there is no such key yet.
    files = {name: home / file for name, file in (
        ("runtime_memory", "memory.key"), ("credentials", "credentials.key")) if (home / file).exists()}
    keys = {name: file.read_text().strip() for name, file in files.items()}
    for file in files.values():
        file.unlink()
    keychain = SimpleNamespace(open=False)

    def read(*, service, account):
        if not keychain.open:
            raise secure_storage.KeyStorageLocked("The macOS Keychain is locked.")
        return keys.get(account)

    monkeypatch.setenv("NULLION_KEY_STORAGE", "keychain")
    monkeypatch.setattr(secure_storage.sys, "platform", "darwin")
    monkeypatch.setattr(secure_storage.shutil, "which", lambda name: "/usr/bin/security")
    monkeypatch.setattr(secure_storage, "_keychain_get", read)
    return keychain


def _pause_with(monkeypatch, pause):
    """Replace only the guard's own pause. A subprocess that is waited for elsewhere uses time.sleep as well."""
    monkeypatch.setattr("nullion.entrypoint_guard.time", SimpleNamespace(sleep=pause))


def _until(ready):
    for _ in range(100):
        if ready():
            return
        threading.Event().wait(0.1)
    pytest.fail("did not happen within 10 seconds")


def _came_back(port, commit):
    """The rule of `nullion update` in 0.13.0, which rolls back when it stays false."""
    def ask(path):
        with urlopen(f"http://127.0.0.1:{port}{path}", timeout=2) as response:
            return json.loads(response.read())

    try:
        ask("/api/health")
        current = str(ask("/api/version").get("current") or "").strip().lower()
    except Exception:
        return False
    return bool(current) and (current.startswith(commit) or commit.startswith(current))


def test_web_waits_for_a_locked_keychain_and_continues_by_itself(home, monkeypatch):
    database = home / "runtime.db"
    runtime = bootstrap_persistent_runtime(database)
    remember_text_fact(runtime.store, owner="workspace:alpha", key="color", value="teal", source="structured")
    runtime.checkpoint(force=True)
    save_encrypted_credentials(SIGN_IN, db_path=database)
    before = _rows(database, "memory"), _rows(database, "encrypted_credentials")
    keychain = _lock_keychain(home, monkeypatch)
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        port = free.getsockname()[1]
    seen, updates = [], []
    monkeypatch.setattr("nullion.updater._current_commit", lambda: "abc1234")

    def meanwhile(_seconds):
        _until(lambda: _came_back(port, "abc1234f"))
        for path in ("/", "/api/status"):
            with pytest.raises(HTTPError) as answer:
                urlopen(f"http://127.0.0.1:{port}{path}", timeout=5)
            seen.append((answer.value.code, answer.value.read().decode()))
        updates.append((_came_back(port, "abc1234f"), _came_back(port, "999")))
        health = json.load(urlopen(f"http://127.0.0.1:{port}/api/health", timeout=5))
        assert health["status"] == "waiting" and health["pid"] and health["started_at"] and "locked" in health["error"]
        elsewhere = Request(f"http://127.0.0.1:{port}/api/health", headers={"Host": "nullion.example"})
        with pytest.raises(HTTPError) as answer:
            urlopen(elsewhere, timeout=5)
        assert answer.value.code == 503 and "locked" not in answer.value.read().decode()
        keychain.open = len(seen) >= 4

    _pause_with(monkeypatch, meanwhile)
    started = []
    monkeypatch.setattr(web_app, "_build_runtime", lambda: (bootstrap_persistent_runtime(database), None, ToolRegistry()))
    monkeypatch.setattr("uvicorn.run", lambda app, **options: started.append(app))
    web_app._run_web_server(SimpleNamespace(host="127.0.0.1", port=port, reload=False, env_file=None))

    assert updates == [(True, False)] * 2  # An update keeps the new version while it waits.
    assert len(started) == 1 and len(seen) == 4 and {code for code, _ in seen} == {503}
    assert "Keychain is locked" in seen[0][1] and json.loads(seen[1][1])["status"] == "waiting"
    assert (_rows(database, "memory"), _rows(database, "encrypted_credentials")) == before


def test_a_lost_sign_in_key_does_not_keep_nullion_from_starting(home, monkeypatch):
    save_encrypted_credentials(SIGN_IN, db_path=home / "runtime.db")
    (home / "credentials.key").unlink()
    _pause_with(monkeypatch, lambda _: pytest.fail("waited"))
    assert start_when_keys_open(lambda: "started") == "started"


def _only_a_paid_key_in_the_environment(monkeypatch):
    for name in ("NULLION_OPENAI_API_KEY", "NULLION_MODEL_PROVIDER", "NULLION_OPENAI_BASE_URL", "OPENAI_BASE_URL"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("NULLION_MODEL", "m")
    monkeypatch.setenv("OPENAI_API_KEY", "sk-made-up")


def test_a_key_in_the_environment_is_enough_when_nothing_was_ever_saved(home, monkeypatch):
    _only_a_paid_key_in_the_environment(monkeypatch)
    client = model_clients.build_model_client_from_settings(load_settings())
    assert isinstance(client, model_clients.OpenAIChatCompletionsModelClient)


@pytest.mark.parametrize("lose", [_use_another_key, lambda home: (home / "credentials.key").unlink(), lambda home: None])
def test_a_model_change_never_moves_a_saved_sign_in_to_a_paid_key(home, monkeypatch, lose):
    database = home / "runtime.db"
    runtime = bootstrap_persistent_runtime(database)
    runtime.model_client = in_use = object()
    save_encrypted_credentials(SIGN_IN, db_path=database)
    _only_a_paid_key_in_the_environment(monkeypatch)
    monkeypatch.setattr(model_clients, "_load_codex_auth_json_tokens", lambda: None)
    monkeypatch.setattr(model_clients, "_refresh_codex_access_token", lambda token: (_ for _ in ()).throw(
        model_clients.ModelClientConfigurationError("offline")))
    lose(home)

    with TestClient(create_app(runtime, orchestrator=None, registry=ToolRegistry())) as client:
        client.post("/api/config/model-force", json={"model_name": "other"})

    assert runtime.model_client is in_use


def test_sign_in_checks_the_key_before_it_opens_the_browser(home, monkeypatch, capsys):
    from nullion import auth

    save_encrypted_credentials(SIGN_IN, db_path=home / "runtime.db")
    monkeypatch.setattr(auth, "codex_oauth_credentials", lambda: pytest.fail("signed in"))
    (home / "credentials.key").unlink()
    for arguments in (["--reauth", "codex"], ["--write-codex-access-token", str(home / "token")], []):
        with pytest.raises(SystemExit) as stopped:
            auth.cli(arguments)
        assert stopped.value.code == 1 and "not signed in yet" in capsys.readouterr().err


def test_a_chat_service_reads_the_key_storage_of_its_own_folder(home, monkeypatch):
    save_encrypted_credentials(SIGN_IN, db_path=home / "runtime.db")
    keychain = _lock_keychain(home, monkeypatch)
    monkeypatch.delenv("NULLION_KEY_STORAGE")
    monkeypatch.delenv("NULLION_HOME", raising=False)
    (home / ".env").write_text("NULLION_KEY_STORAGE=keychain\n")
    (home / ".env").chmod(0o600)
    waited = []

    def unlock(seconds):
        waited.append(seconds)
        keychain.open = True

    _pause_with(monkeypatch, unlock)
    assert start_when_keys_open(
        lambda: "started", checkpoint_path=home / "runtime.db", env_path=home / ".env") == "started"
    assert waited == [30.0] and not (home / "credentials.key").exists()


@pytest.mark.parametrize("sign_in", [True, False])
def test_an_update_keeps_the_new_version_while_the_keychain_asks(home, monkeypatch, sign_in):
    """A Keychain that shows its password window does not answer at all until somebody does."""
    database = home / "runtime.db"
    runtime = bootstrap_persistent_runtime(database)
    remember_text_fact(runtime.store, owner="workspace:alpha", key="color", value="teal", source="structured")
    runtime.checkpoint(force=True)
    if sign_in:
        save_encrypted_credentials(SIGN_IN, db_path=database)
    keychain = _lock_keychain(home, monkeypatch)
    answer, asked, breaks, started = secure_storage._keychain_get, [], threading.Event(), []
    released = threading.Event()

    def ask(**names):
        asked.append(names)
        if len(asked) == 1:
            breaks.wait(20)  # The first try ends without an answer, the second one starts.
        else:
            released.wait(20)
        return answer(**names)

    monkeypatch.setattr(secure_storage, "_keychain_get", ask)
    monkeypatch.setattr(secure_storage, "_keychain_set", lambda **_: pytest.fail("a key was written"))
    _pause_with(monkeypatch, lambda _: None)
    monkeypatch.setattr("nullion.updater._current_commit", lambda: "abc1234")
    monkeypatch.setattr(web_app, "_build_runtime", lambda: (bootstrap_persistent_runtime(database), None, ToolRegistry()))
    monkeypatch.setattr("uvicorn.run", lambda app, **options: started.append(app))
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        port = free.getsockname()[1]
    web = threading.Thread(target=web_app._run_web_server, daemon=True, args=[
        SimpleNamespace(host="127.0.0.1", port=port, reload=False, env_file=None)])
    web.start()
    _until(lambda: _came_back(port, "abc1234f"))
    assert not _came_back(port, "999")
    breaks.set()
    _until(lambda: len(asked) == 2)
    assert _came_back(port, "abc1234f") and not started
    keychain.open = True
    released.set()
    web.join(20)
    assert len(started) == 1 and not (home / "memory.key").exists() and not (home / "credentials.key").exists()


def test_an_open_keychain_shows_no_waiting_page(home, monkeypatch):
    save_encrypted_credentials(SIGN_IN, db_path=home / "runtime.db")
    (home / "memory.key").write_bytes(Fernet.generate_key())
    _lock_keychain(home, monkeypatch).open = True
    wait_for_saved_keys(lambda reason: pytest.fail("waited"))


@pytest.mark.parametrize("lost", ["credentials.key", "memory.key"])
def test_a_lost_key_file_is_reported_and_not_waited_for(home, monkeypatch, lost):
    database = home / "runtime.db"
    runtime = bootstrap_persistent_runtime(database)
    remember_text_fact(runtime.store, owner="workspace:alpha", key="color", value="teal", source="structured")
    runtime.checkpoint(force=True)
    save_encrypted_credentials(SIGN_IN, db_path=database)
    (home / lost).unlink()

    def locked(**_):
        raise secure_storage.KeyStorageLocked("No key service answers.")

    monkeypatch.setattr(secure_storage, "_keychain_get", locked)
    monkeypatch.setattr(secure_storage, "_system_key_get", locked)
    _pause_with(monkeypatch, lambda _: pytest.fail("waited"))
    wait_for_saved_keys(lambda reason: pytest.fail("waited"))
    if lost == "credentials.key":
        assert start_when_keys_open(lambda: bootstrap_persistent_runtime(database)) is not None
    else:
        with pytest.raises(secure_storage.KeyStorageError, match="--replace-lost-key"):
            bootstrap_persistent_runtime(database)
