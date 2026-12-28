"""A second Nullion uses the first one's ChatGPT sign-in and can never sign it out."""
import base64
import json
import time
from types import SimpleNamespace

import pytest

from nullion import credential_store, model_clients, secure_storage


def token(name, *, account="account", expires=3600):
    claims = {"exp": time.time() + expires, "jti": name, "https://api.openai.com/auth": {"chatgpt_account_id": account}}
    return "e30." + base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=") + ".x"


def save(home, access, refresh):
    home.mkdir(exist_ok=True)
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("NULLION_CREDENTIALS_KEY_PATH", str(home / "credentials.key"))
        credential_store.save_encrypted_credentials(
            {"provider": "codex", "keys": {"codex": access}, "refresh_token": refresh}, db_path=home / "runtime.db")


@pytest.fixture
def installs(tmp_path, monkeypatch):
    for name in ("NULLION_CREDENTIALS_KEY_PATH", "NULLION_CREDENTIALS_DB_PATH", "NULLION_CHECKPOINT_PATH", "CODEX_HOME"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    owner, second = tmp_path / "owner", tmp_path / "second"
    save(owner, token("owner"), "owner-renewal")
    save(second, token("old", account="other"), "old-renewal")
    monkeypatch.setenv("NULLION_CREDENTIALS_DB_PATH", str(second / "runtime.db"))
    monkeypatch.setenv("NULLION_CREDENTIALS_KEY_PATH", str(second / "credentials.key"))
    monkeypatch.setenv("NULLION_CODEX_SIGN_IN_HOME", str(owner))

    def renewed(_):
        raise AssertionError("only the owner may renew the sign-in")

    monkeypatch.setattr(model_clients, "_refresh_codex_access_token", renewed)
    return owner, second


def client(access="", refresh="old-renewal"):
    return model_clients.build_model_client_from_settings(SimpleNamespace(model=SimpleNamespace(
        provider="codex", openai_api_key=access, codex_refresh_token=refresh, openai_model="m",
        openai_base_url=None, reasoning_effort=None)))


def contents(home):
    return {path.name: path.read_bytes() for path in home.iterdir() if not path.name.endswith(("-shm", "-wal"))}


@pytest.mark.parametrize("own", ["", "sk-platform", token("old", account="other")])
def test_it_uses_the_owners_access_token_and_nothing_of_its_own(installs, own):
    owner, _ = installs
    before = contents(owner)
    built = client(own)
    assert model_clients._extract_chatgpt_account_id(built.api_key) == "account"
    assert not built.refresh_token
    assert contents(owner) == before


def test_after_the_owner_renewed_it_goes_on_with_the_new_token(installs):
    owner, second = installs
    built, before = client(), contents(second)
    save(owner, renewed := token("renewed"), "next-renewal")
    assert built._refresh_access_token_after_401()
    assert built.api_key == renewed and not built.refresh_token
    assert contents(second) == before


def test_an_expired_sign_in_waits_for_the_owner(installs):
    owner, second = installs
    save(owner, token("expired", expires=-60), "owner-renewal")
    before = contents(second)
    built = client()
    # It is refused, and only the owner can change that.
    assert not built._refresh_access_token_after_401()
    save(owner, renewed := token("renewed"), "next-renewal")
    assert built._refresh_access_token_after_401() and built.api_key == renewed
    assert contents(second) == before


def test_a_token_renewed_during_the_start_is_not_copied(installs, monkeypatch):
    owner, second = installs
    save(owner, token("expired", expires=-60), "owner-renewal")
    before, read = contents(second), model_clients._load_borrowed_codex_tokens

    def renewed_meanwhile(home):
        found = read(home)
        save(owner, token("renewed"), "next-renewal")
        return found

    monkeypatch.setattr(model_clients, "_load_borrowed_codex_tokens", renewed_meanwhile)
    assert not model_clients._jwt_is_expired(client().api_key)
    assert contents(second) == before


@pytest.mark.parametrize("own, owners", [("local", "keychain"), ("keychain", "local")])
def test_the_owners_own_setting_says_where_its_key_is(installs, monkeypatch, own, owners):
    from cryptography.fernet import Fernet

    owner, _ = installs
    key, wrong = (owner / "credentials.key").read_text(), Fernet.generate_key().decode()
    in_file, in_store = (wrong, key) if owners == "keychain" else (key, wrong)
    (owner / "credentials.key").write_text(in_file)
    for read in ("_keychain_get", "_system_key_get"):
        monkeypatch.setattr(secure_storage, read, lambda **_: in_store)
    monkeypatch.setenv("NULLION_KEY_STORAGE", own)
    (owner / ".env").write_text(f'NULLION_KEY_STORAGE="{owners}"\n')
    assert model_clients._extract_chatgpt_account_id(client().api_key) == "account"


def test_a_locked_key_store_says_where_to_sign_in(installs, monkeypatch):
    owner, _ = installs

    def locked(**_):
        raise secure_storage.KeyStorageError("locked")

    for read in ("_keychain_get", "_system_key_get"):
        monkeypatch.setattr(secure_storage, read, locked)
    (owner / ".env").write_text("NULLION_KEY_STORAGE=system\n")
    with pytest.raises(model_clients.ModelClientConfigurationError, match="other Nullion"):
        client()


def test_its_own_folder_keeps_its_own_sign_in(installs, monkeypatch):
    _, second = installs
    monkeypatch.setenv("NULLION_CODEX_SIGN_IN_HOME", str(second))
    assert model_clients._load_persisted_codex_tokens().refresh_token == "old-renewal"


@pytest.mark.parametrize("storage", ["local", "keychain", "system"])
def test_a_missing_key_of_the_owner_is_never_created(installs, monkeypatch, storage):
    owner, _ = installs
    (owner / ".env").write_text(f"NULLION_KEY_STORAGE={storage}\n")
    monkeypatch.setattr(secure_storage, "_keychain_get", lambda **_: None)
    monkeypatch.setattr(secure_storage, "_system_key_get", lambda **_: None)
    for change in ("_keychain_set", "_system_key_set"):
        monkeypatch.setattr(secure_storage, change, lambda **_: pytest.fail("the owner's key store was changed"))
    (owner / "credentials.key").unlink()
    assert credential_store.read_other_install_credentials(owner) is None
    assert not (owner / "credentials.key").exists()


def test_without_the_setting_the_own_sign_in_is_used(installs, monkeypatch):
    monkeypatch.delenv("NULLION_CODEX_SIGN_IN_HOME")
    assert model_clients._load_persisted_codex_tokens().refresh_token == "old-renewal"
