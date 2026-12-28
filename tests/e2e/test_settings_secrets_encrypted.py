"""A key saved in Settings is used, shown as set, survives a restart and is nowhere readable on disk."""
import os

from fastapi.testclient import TestClient

from nullion import env_secrets
from nullion.config import load_env_file_into_environ, load_settings
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolRegistry
from nullion.web_app import create_app


def test_token_saved_in_settings_is_encrypted_and_survives_a_restart(tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text("NULLION_LOG_LEVEL=INFO\nNULLION_DISCORD_BOT_TOKEN=made-up-old\n")
    env_file.chmod(0o600)
    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    monkeypatch.setenv("NULLION_ENV_FILE", str(env_file))
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    monkeypatch.setenv("NULLION_DISCORD_BOT_TOKEN", "made-up-old")
    env_secrets.move_secrets(env_file, apply=True)
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    with TestClient(create_app(runtime, orchestrator=None, registry=ToolRegistry())) as client:
        saved = client.post("/api/config", json={"discord_enabled": True, "discord_bot_token": "made-up-new"})
        assert saved.status_code == 200, saved.text
        assert "made-up-new" not in client.get("/api/config").text
    assert not any(b"made-up" in path.read_bytes() for path in tmp_path.rglob("*") if path.is_file())

    monkeypatch.delenv("NULLION_DISCORD_BOT_TOKEN")
    load_env_file_into_environ(env_file)
    assert os.environ["NULLION_DISCORD_BOT_TOKEN"] == "made-up-new"
    assert load_settings(env_path=env_file).discord.bot_token == "made-up-new"
