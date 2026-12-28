from __future__ import annotations

import subprocess

import pytest
from cryptography.fernet import Fernet

from nullion import secure_storage


@pytest.fixture(autouse=True)
def _nothing_remembered(monkeypatch):
    monkeypatch.setattr(secure_storage, "_read_keys", {})
    monkeypatch.setattr(secure_storage, "_locked", {})


def test_local_key_storage_creates_0600_key(tmp_path):
    key_path = tmp_path / "chat_history.key"

    key = secure_storage.load_or_create_fernet_key(key_path, storage="local")

    Fernet(key)
    assert key_path.exists()
    assert key_path.stat().st_mode & 0o777 == 0o600
    assert secure_storage.load_or_create_fernet_key(key_path, storage="local") == key


def test_keychain_storage_migrates_local_key_and_removes_file(tmp_path, monkeypatch):
    key_path = tmp_path / "chat_history.key"
    existing_key = Fernet.generate_key()
    key_path.write_bytes(existing_key + b"\n")
    stored: dict[tuple[str, str], str] = {}

    monkeypatch.setattr(secure_storage.sys, "platform", "darwin")
    monkeypatch.setattr(secure_storage.shutil, "which", lambda name: "/usr/bin/security")
    monkeypatch.setattr(
        secure_storage,
        "_keychain_get",
        lambda *, service, account: stored.get((service, account)),
    )

    def fake_set(*, service: str, account: str, value: str) -> None:
        stored[(service, account)] = value

    monkeypatch.setattr(secure_storage, "_keychain_set", fake_set)

    key = secure_storage.load_or_create_fernet_key(key_path, storage="keychain")

    assert key == existing_key
    assert stored[(secure_storage.KEYCHAIN_SERVICE, secure_storage.KEYCHAIN_ACCOUNT)] == existing_key.decode("ascii")
    assert not key_path.exists()


def test_keychain_storage_reads_existing_keychain_value(tmp_path, monkeypatch):
    key_path = tmp_path / "chat_history.key"
    keychain_key = Fernet.generate_key().decode("ascii")

    monkeypatch.setattr(secure_storage.sys, "platform", "darwin")
    monkeypatch.setattr(secure_storage.shutil, "which", lambda name: "/usr/bin/security")
    monkeypatch.setattr(secure_storage, "_keychain_get", lambda *, service, account: keychain_key)

    key = secure_storage.load_or_create_fernet_key(key_path, storage="keychain")

    assert key == keychain_key.encode("ascii")
    assert not key_path.exists()


def test_system_storage_migrates_local_key_and_removes_file(tmp_path, monkeypatch):
    key_path = tmp_path / "chat_history.key"
    existing_key = Fernet.generate_key()
    key_path.write_bytes(existing_key + b"\n")
    stored: dict[tuple[str, str], str] = {}

    monkeypatch.setattr(secure_storage.sys, "platform", "win32")
    monkeypatch.setattr(
        secure_storage,
        "_system_key_get",
        lambda *, service, account: stored.get((service, account)),
    )

    def fake_set(*, service: str, account: str, value: str) -> None:
        stored[(service, account)] = value

    monkeypatch.setattr(secure_storage, "_system_key_set", fake_set)

    key = secure_storage.load_or_create_fernet_key(key_path, storage="system")

    assert key == existing_key
    assert stored[(secure_storage.KEYCHAIN_SERVICE, secure_storage.KEYCHAIN_ACCOUNT)] == existing_key.decode("ascii")
    assert not key_path.exists()


def test_system_storage_reads_existing_system_key(tmp_path, monkeypatch):
    key_path = tmp_path / "chat_history.key"
    system_key = Fernet.generate_key().decode("ascii")

    monkeypatch.setattr(secure_storage.sys, "platform", "linux")
    monkeypatch.setattr(secure_storage, "_system_key_get", lambda *, service, account: system_key)

    key = secure_storage.load_or_create_fernet_key(key_path, storage="system")

    assert key == system_key.encode("ascii")
    assert not key_path.exists()


class FakeKeychain:
    """Answers like macOS `security`, including its exit codes."""

    def __init__(self, monkeypatch, value=None, refuse=False):
        self.value, self.refuse, self.writes, self.calls = value, refuse, 0, 0
        monkeypatch.setattr(secure_storage.sys, "platform", "darwin")
        monkeypatch.setattr(secure_storage.shutil, "which", lambda name: "/usr/bin/security")
        monkeypatch.setattr(secure_storage.subprocess, "run", self.run)

    def run(self, command, **_):
        self.calls += 1
        if self.refuse == "hangs":
            raise subprocess.TimeoutExpired(command, 30)
        if self.refuse:
            return subprocess.CompletedProcess(command, 128, "", "User canceled the operation.")
        if command[1] == "find-generic-password":
            return subprocess.CompletedProcess(command, 0 if self.value else 44, self.value or "", "")
        assert "-U" not in command
        self.writes += 1
        if self.value:
            return subprocess.CompletedProcess(command, 45, "", "already exists")
        self.value = command[command.index("-w") + 1]
        return subprocess.CompletedProcess(command, 0, "", "")


def _token(key):
    return Fernet(key).encrypt(b"saved").decode()


def test_an_unreachable_keychain_never_leads_to_a_new_key(tmp_path, monkeypatch):
    key = Fernet.generate_key().decode()
    keychain = FakeKeychain(monkeypatch, key, refuse=True)

    for sample in (None, lambda: None, lambda: _token(key)):
        with pytest.raises(secure_storage.KeyStorageError):
            secure_storage.load_or_create_fernet_key(
                tmp_path / "memory.key", storage="keychain", encrypted_sample=sample)

    assert keychain.calls == 1  # Not once for every saved row.
    keychain.refuse = False
    secure_storage._locked.clear()  # A moment later.
    assert secure_storage.load_or_create_fernet_key(tmp_path / "memory.key", storage="keychain") == key.encode()
    assert keychain.writes == 0


@pytest.mark.parametrize("storage", ["local", "keychain"])
def test_a_missing_key_is_only_created_while_nothing_is_encrypted(tmp_path, monkeypatch, storage):
    keychain = FakeKeychain(monkeypatch)
    path = tmp_path / "memory.key"
    lost = _token(Fernet.generate_key())

    def unreadable():
        raise OSError("disk")

    for sample in (lambda: lost, unreadable):
        with pytest.raises(secure_storage.KeyStorageError):
            secure_storage.load_or_create_fernet_key(path, storage=storage, encrypted_sample=sample)
        assert not path.exists() and keychain.value is None

    key = secure_storage.load_or_create_fernet_key(path, storage=storage, encrypted_sample=lambda: None)
    assert secure_storage.load_or_create_fernet_key(path, storage=storage, encrypted_sample=lambda: _token(key)) == key


def test_another_process_that_saved_its_key_first_wins(tmp_path, monkeypatch):
    first = Fernet.generate_key()
    keychain = FakeKeychain(monkeypatch)
    path = tmp_path / "memory.key"

    def meanwhile():
        keychain.value = first.decode()
        path.write_bytes(first)

    for storage in ("keychain", "local"):
        keychain.value = None
        secure_storage._read_keys.clear()
        path.unlink(missing_ok=True)
        assert secure_storage.load_or_create_fernet_key(path, storage=storage, encrypted_sample=meanwhile) == first


def test_local_storage_takes_over_only_the_keychain_key_that_opens_the_data(tmp_path, monkeypatch):
    key = Fernet.generate_key()
    FakeKeychain(monkeypatch, key.decode())
    path = tmp_path / "chat_history.key"

    with pytest.raises(secure_storage.KeyStorageError):
        secure_storage.load_or_create_fernet_key(
            path, storage="local", encrypted_sample=lambda: _token(Fernet.generate_key()))
    assert not path.exists()

    assert secure_storage.load_or_create_fernet_key(
        path, storage="local", encrypted_sample=lambda: _token(key)) == key
    assert path.stat().st_mode & 0o777 == 0o600


def test_a_damaged_key_file_is_reported_and_kept(tmp_path):
    path = tmp_path / "memory.key"
    path.write_bytes(b"half a k")

    with pytest.raises(secure_storage.KeyStorageError):
        secure_storage.load_or_create_fernet_key(path, storage="local")

    assert path.read_bytes() == b"half a k"


def test_a_key_that_was_read_stays_when_the_keychain_is_locked_later(tmp_path, monkeypatch):
    key = Fernet.generate_key()
    keychain = FakeKeychain(monkeypatch, key.decode())
    path = tmp_path / "memory.key"
    assert secure_storage.load_or_create_fernet_key(path, storage="keychain") == key
    keychain.refuse = True
    assert secure_storage.load_or_create_fernet_key(path, storage="keychain") == key


def test_a_keychain_that_never_answers_is_locked_and_no_key_is_shown(tmp_path, monkeypatch):
    FakeKeychain(monkeypatch, refuse="hangs")
    with pytest.raises(secure_storage.KeyStorageLocked):
        secure_storage.load_or_create_fernet_key(tmp_path / "memory.key", storage="keychain")
    with pytest.raises(secure_storage.KeyStorageLocked) as failure:
        secure_storage._keychain_set(service="s", account="a", value="made-up-key")
    assert "made-up-key" not in str(failure.value) and failure.value.__suppress_context__


@pytest.mark.parametrize("found", ["the old key", "another key", "locked", None])
def test_a_key_that_is_only_in_the_system_storage_is_not_lost(tmp_path, monkeypatch, capsys, found):
    from cryptography.fernet import Fernet
    from nullion import secure_storage
    from nullion.credential_store import save_encrypted_credentials

    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    monkeypatch.delenv("NULLION_CREDENTIALS_KEY_PATH", raising=False)
    save_encrypted_credentials({"provider": "openai", "api_key": "made-up"}, db_path=tmp_path / "runtime.db")
    key = tmp_path / "credentials.key"
    old = key.read_text().strip()
    key.unlink()

    def read(**_):
        if found == "locked":
            raise secure_storage.KeyStorageLocked("locked")
        return {"the old key": old, "another key": Fernet.generate_key().decode()}.get(found)

    monkeypatch.setattr(secure_storage, "_keychain_get", read)
    monkeypatch.setattr(secure_storage, "_system_key_get", read)
    if found == "the old key":
        with pytest.raises(secure_storage.KeyStorageError, match="is not lost: it is in"):
            secure_storage.replace_lost_key("credentials")
        assert not key.exists()
        return
    secure_storage.replace_lost_key("credentials")
    assert key.read_text().strip() != old
    assert ("may still be there" in capsys.readouterr().err) is (found == "locked")
