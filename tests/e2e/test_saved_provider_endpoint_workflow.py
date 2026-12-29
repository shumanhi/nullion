"""Saving and selecting a local endpoint preserves the other provider at the API boundary."""
import os

import pytest
from fastapi.testclient import TestClient

from nullion import chat_store, web_app
from nullion.credential_store import load_encrypted_credentials, save_encrypted_credentials
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolRegistry

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker API and SQLite E2E")


@pytest.mark.parametrize("keyed", [True, False])
def test_select_saved_local_provider_and_switch_back_without_losing_endpoint(tmp_path, monkeypatch, keyed):
    home = tmp_path / "home"
    home.mkdir()
    env = home / ".env"
    env.write_text('NULLION_MODEL_PROVIDER="openai"\nNULLION_MODEL="original-model"\n')
    env.chmod(0o600)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("NULLION_HOME", str(home))
    monkeypatch.setenv("NULLION_ENV_FILE", str(env))
    monkeypatch.setenv("NULLION_MODEL_PROVIDER", "openai")
    monkeypatch.setenv("NULLION_MODEL", "original-model")
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "0")
    monkeypatch.delenv("OPENAI_BASE_URL", raising=False)
    monkeypatch.delenv("NULLION_OPENAI_BASE_URL", raising=False)
    monkeypatch.setattr(chat_store, "_store", None)
    monkeypatch.setattr(web_app, "_find_env_path", lambda: env)
    database = home / "runtime.db"
    original = {"provider": "openai", "model": "original-model", "api_key": "sk-original",
                "keys": {"openai": "sk-original", "custom": "local-key"},
                "models": {"openai": "original-model", "custom": "local-model"},
                "base_urls": {"custom": "http://127.0.0.1:1234/v1"}}
    if not keyed:
        original["keys"].pop("custom")
    monkeypatch.setenv("OPENAI_API_KEY", "sk-original")
    monkeypatch.setenv("NULLION_OPENAI_API_KEY", "sk-original")
    with env.open("a") as stream:
        stream.write('OPENAI_BASE_URL="http://old.invalid/v1"\n')
    save_encrypted_credentials(original, db_path=database)
    runtime = bootstrap_persistent_runtime(database)
    with TestClient(web_app.create_app(runtime, orchestrator=None, registry=ToolRegistry())) as client:
        header = client.get("/api/config/header").json()
        assert header["model_provider"] == "openai"
        assert header["model_name"] == "original-model"
        assert header["providers_configured"]["custom"] is True
        assert load_encrypted_credentials(db_path=database) == original
        with monkeypatch.context() as failure:
            def cannot_save(_, *, before):
                raise OSError("simulated persistence failure")
            failure.setattr(web_app, "_write_credentials_json", cannot_save)
            rejected = client.post("/api/config", json={"model_provider": "custom", "model_name": "local-model"})
            assert rejected.status_code == 500
            assert load_encrypted_credentials(db_path=database) == original
            assert os.environ["NULLION_MODEL_PROVIDER"] == "openai"
            assert not os.environ.get("NULLION_OPENAI_BASE_URL")
        for provider, model in [("custom", "local-model"), ("openai", "original-model"), ("custom", "local-model")]:
            response = client.post("/api/config", json={"model_provider": provider, "model_name": model})
            assert response.status_code == 200 and response.json()["ok"], response.text
            saved = load_encrypted_credentials(db_path=database)
            assert saved["base_urls"]["custom"] == "http://127.0.0.1:1234/v1"
            assert saved["keys"]["openai"] == "sk-original"
            expected_url = "http://127.0.0.1:1234/v1" if provider == "custom" else None
            assert saved.get("base_url") == expected_url
            assert "old.invalid" not in env.read_text()
            assert saved.get("api_key") == original["keys"].get(provider)
            for key in ("OPENAI_API_KEY", "NULLION_OPENAI_API_KEY"):
                assert os.environ.get(key) == original["keys"].get(provider)
        response = client.post("/api/config", json={"model_name": "local-model"})
        assert response.status_code == 200 and response.json()["ok"]
        assert 'NULLION_OPENAI_BASE_URL="http://127.0.0.1:1234/v1"' in env.read_text()
