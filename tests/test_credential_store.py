from __future__ import annotations

from copy import deepcopy
import json
import os
import sqlite3

from hypothesis import given, strategies as st
import pytest

from nullion.credential_store import (
    read_other_install_credentials,
    CredentialsUnreadable,
    credentials_from_env,
    load_encrypted_credentials,
    migrate_credentials_json_to_db,
    migrate_env_credentials_to_db,
    save_encrypted_credentials,
)

VALUES = st.sampled_from(["a", "b", "c"])
CREDENTIALS = st.dictionaries(VALUES, st.one_of(VALUES, st.dictionaries(VALUES, VALUES, max_size=2)), max_size=3)


def test_encrypted_credentials_round_trip_without_plaintext(tmp_path) -> None:
    db_path = tmp_path / "runtime.db"
    creds = {"provider": "openai", "api_key": "sk-test-secret", "model": "gpt-5.5"}

    save_encrypted_credentials(creds, db_path=db_path)

    assert load_encrypted_credentials(db_path=db_path) == creds
    raw = db_path.read_bytes()
    assert b"sk-test-secret" not in raw
    with sqlite3.connect(db_path) as conn:
        stored = conn.execute("SELECT payload FROM encrypted_credentials").fetchone()[0]
    assert "sk-test-secret" not in stored


def test_legacy_credentials_json_migrates_and_removes_plaintext(tmp_path) -> None:
    json_path = tmp_path / "credentials.json"
    json_path.write_text(
        json.dumps(
            {
                "provider": "codex",
                "api_key": "access-secret",
                "refresh_token": "refresh-secret",
                "model": "gpt-5.5",
            }
        ),
        encoding="utf-8",
    )
    db_path = tmp_path / "runtime.db"

    migrated = migrate_credentials_json_to_db(json_path, db_path=db_path)

    assert migrated["provider"] == "codex"
    stored = load_encrypted_credentials(db_path=db_path)
    assert stored["refresh_token"] == "refresh-secret"
    assert stored["keys"]["codex"] == "access-secret"
    assert stored["models"]["codex"] == "gpt-5.5"
    assert not json_path.exists()
    assert b"refresh-secret" not in db_path.read_bytes()


def test_legacy_credentials_json_preserves_codex_when_existing_db_has_other_provider(tmp_path) -> None:
    json_path = tmp_path / "credentials.json"
    json_path.write_text(
        json.dumps(
            {
                "provider": "codex",
                "api_key": "codex-access",
                "refresh_token": "codex-refresh",
                "model": "gpt-5.5",
            }
        ),
        encoding="utf-8",
    )
    db_path = tmp_path / "runtime.db"
    save_encrypted_credentials(
        {
            "provider": "openrouter",
            "api_key": "sk-or-secret",
            "model": "qwen/qwen3.6-flash",
            "keys": {"openrouter": "sk-or-secret"},
            "models": {"openrouter": "qwen/qwen3.6-flash"},
        },
        db_path=db_path,
    )

    migrated = migrate_credentials_json_to_db(json_path, db_path=db_path)

    assert migrated["provider"] == "openrouter"
    assert migrated["api_key"] == "sk-or-secret"
    assert migrated["refresh_token"] == "codex-refresh"
    assert migrated["keys"]["openrouter"] == "sk-or-secret"
    assert migrated["keys"]["codex"] == "codex-access"
    assert migrated["models"]["openrouter"] == "qwen/qwen3.6-flash"
    assert migrated["models"]["codex"] == "gpt-5.5"
    assert not json_path.exists()


def test_env_credentials_migrate_to_db_without_clobbering_existing(tmp_path) -> None:
    db_path = tmp_path / "runtime.db"
    save_encrypted_credentials(
        {"provider": "codex", "api_key": "oauth-token", "model": "gpt-5.5"},
        db_path=db_path,
    )

    migrated = migrate_env_credentials_to_db(
        db_path=db_path,
        env={
            "NULLION_MODEL_PROVIDER": "openrouter",
            "NULLION_MODEL": "openai/gpt-4o",
            "OPENROUTER_API_KEY": "sk-or-secret",
        },
        overwrite=False,
    )

    assert migrated["provider"] == "codex"
    assert migrated["api_key"] == "oauth-token"
    assert migrated["keys"]["openrouter"] == "sk-or-secret"


def test_env_credentials_can_overwrite_during_fresh_install(tmp_path) -> None:
    db_path = tmp_path / "runtime.db"
    save_encrypted_credentials({"provider": "openai", "api_key": "old", "model": "old-model"}, db_path=db_path)

    migrated = migrate_env_credentials_to_db(
        db_path=db_path,
        env={
            "NULLION_MODEL_PROVIDER": "gemini",
            "NULLION_MODEL": "models/gemini-2.5-flash",
            "GEMINI_API_KEY": "AIza-secret",
        },
        overwrite=True,
    )

    assert credentials_from_env({"NULLION_MODEL_PROVIDER": "gemini", "GEMINI_API_KEY": "AIza-secret"})["provider"] == "gemini"
    assert migrated["provider"] == "gemini"
    assert migrated["api_key"] == "AIza-secret"
    assert migrated["model"] == "models/gemini-2.5-flash"


def _written_by_something_else(path) -> None:
    os.utime(path, ns=(0, path.stat().st_mtime_ns + 10**9))  # So the known credentials are not taken for the newest.


@pytest.fixture
def busy_database(monkeypatch):
    """Let one read work or fail, as a database does that something else keeps busy."""
    from nullion import credential_store
    connect, state = credential_store.sqlite_connection, {"busy": False}

    def open_database(*args, **kwargs):
        if state["busy"]:
            raise sqlite3.OperationalError("database is locked")
        return connect(*args, **kwargs)

    monkeypatch.setattr(credential_store, "sqlite_connection", open_database)
    return state


def test_a_failed_read_is_not_the_same_as_nothing_saved(tmp_path, busy_database) -> None:
    db_path = tmp_path / "runtime.db"
    assert load_encrypted_credentials(db_path=db_path) is None
    with sqlite3.connect(db_path) as conn:
        conn.execute("CREATE TABLE something_else (id TEXT)")
    assert load_encrypted_credentials(db_path=db_path) is None
    save_encrypted_credentials({"provider": "openai"}, db_path=db_path)
    busy_database["busy"] = True
    with pytest.raises(CredentialsUnreadable, match="could not be read"):
        load_encrypted_credentials(db_path=db_path)
    assert read_other_install_credentials(tmp_path) is None


def test_a_busy_database_stops_a_save_but_not_the_use_of_known_keys(tmp_path, busy_database) -> None:
    from nullion.runtime_config import _load_credentials, forget_loaded_credentials
    path = tmp_path / "credentials.json"
    saved = {"provider": "openai", "keys": {"openai": "made-up"}}
    save_encrypted_credentials(saved, db_path=tmp_path / "runtime.db")
    assert _load_credentials(path) == saved
    _written_by_something_else(tmp_path / "runtime.db")
    busy_database["busy"] = True
    assert _load_credentials(path) == saved
    with pytest.raises(CredentialsUnreadable):
        _load_credentials(path, strict=True)
    forget_loaded_credentials()
    assert _load_credentials(path) == {}
    busy_database["busy"] = False
    assert _load_credentials(path) == saved


def test_two_saves_from_the_same_read_keep_both_changes(tmp_path) -> None:
    db_path = tmp_path / "runtime.db"
    start = {"provider": "openai", "model": "a", "base_url": "https://old.example",
             "keys": {"openai": "one", "groq": "two"}}
    save_encrypted_credentials(start, db_path=db_path)
    first = {**start, "keys": {**start["keys"], "mistral": "three"}, "refresh_token": "new"}
    second = {**start, "model": "c", "keys": {"openai": "changed"}, "models": {"groq": "b"}}
    save_encrypted_credentials(first, before=start, db_path=db_path)
    save_encrypted_credentials(second, before=start, db_path=db_path)
    assert load_encrypted_credentials(db_path=db_path) == {
        "provider": "openai", "model": "c", "base_url": "https://old.example", "refresh_token": "new",
        "models": {"groq": "b"},
        "keys": {"openai": "changed", "mistral": "three"}}


def test_two_saves_never_mix_the_values_of_two_providers(tmp_path) -> None:
    start = {"provider": "codex", "api_key": "sign-in", "model": "a"}
    groq = {"provider": "groq", "api_key": "groq-key", "model": "b", "base_url": "https://groq.example"}
    anthropic = {"provider": "anthropic", "api_key": "anthropic-key", "model": "c"}
    renewed = {**start, "api_key": "renewed", "keys": {"codex": "renewed"}}

    def saved_after(*saves):
        save_encrypted_credentials(start, db_path=tmp_path / "runtime.db")
        for save in saves:
            save_encrypted_credentials(save, before=start, db_path=tmp_path / "runtime.db")
        return load_encrypted_credentials(db_path=tmp_path / "runtime.db")

    assert saved_after(groq, anthropic) == anthropic
    assert saved_after(anthropic, groq) == groq
    assert saved_after(groq, renewed) == {**groq, "keys": {"codex": "renewed"}}
    assert saved_after(renewed, {**start, "model": "d"}) == {**renewed, "model": "d"}


@given(start=CREDENTIALS, ours=CREDENTIALS, theirs=CREDENTIALS)
def test_a_save_puts_in_exactly_its_own_changes(start, ours, theirs) -> None:
    from nullion.credential_store import _apply_changes
    assert _apply_changes(deepcopy(start), start, ours) == ours
    assert _apply_changes(deepcopy(theirs), start, start) == theirs
    merged = _apply_changes(deepcopy(theirs), start, ours)
    for name in start.keys() | ours.keys() | theirs.keys():
        if start.get(name) == ours.get(name):
            assert merged.get(name) == theirs.get(name)
        elif start.get(name) == theirs.get(name):
            assert merged.get(name) == ours.get(name)


def test_settings_keep_the_known_sign_in_while_the_database_is_busy(tmp_path, busy_database, monkeypatch) -> None:
    from nullion import auth
    from nullion.config import load_settings
    for name in ("NULLION_OPENAI_API_KEY", "OPENAI_API_KEY", "NULLION_MODEL_PROVIDER"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(auth, "CREDENTIALS_PATH", tmp_path / "credentials.json")
    monkeypatch.setattr(auth, "_credentials_path", lambda: tmp_path / "credentials.json")
    save_encrypted_credentials({"provider": "openai", "api_key": "made-up", "model": "a"}, db_path=tmp_path / "runtime.db")
    assert load_settings().model.openai_api_key == "made-up"
    _written_by_something_else(tmp_path / "runtime.db")
    busy_database["busy"] = True
    assert load_settings().model.openai_api_key == "made-up"
