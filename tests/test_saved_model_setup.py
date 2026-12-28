"""Saving one provider keeps the others, and every provider gets its own key."""
from __future__ import annotations

import base64
import json

import pytest

from nullion import auth, model_clients
from nullion.config import load_settings
from nullion.skill_pack_installer import _install_github_archive_source, _parse_github_repo_url


def _sign_in() -> str:
    parts = ({"alg": "x"}, {"exp": 9999999999, "https://api.openai.com/auth": {"chatgpt_account_id": "acc"}})
    return ".".join(base64.urlsafe_b64encode(json.dumps(part).encode()).decode().rstrip("=") for part in parts) + ".s"


def test_setting_up_a_provider_keeps_the_other_saved_ones():
    saved = {"provider": "anthropic", "api_key": "k-ant", "model": "claude-a", "refresh_token": "ref",
             "keys": {"groq": "k-groq"}, "models": {"anthropic": "claude-a, claude-b"}, "media_models": {"openai": "m"}}
    result = auth.merge_provider_credentials(
        saved, {"provider": "openai", "api_key": "k-oai", "model": "gpt-x"}, activate=True)
    assert result["keys"] == {"groq": "k-groq", "anthropic": "k-ant", "openai": "k-oai"}
    assert result["models"] == {"anthropic": "claude-a, claude-b", "openai": "gpt-x"}
    assert (result["provider"], result["api_key"], result["model"]) == ("openai", "k-oai", "gpt-x")
    assert result["refresh_token"] == "ref" and result["media_models"] == {"openai": "m"}


def test_renewed_sign_in_does_not_replace_the_provider_in_use():
    result = auth.merge_provider_credentials(
        {"provider": "anthropic", "api_key": "k-ant", "model": "claude-a"},
        {"provider": "codex", "api_key": "access", "refresh_token": "ref", "model": "gpt-5.5"}, activate=False)
    assert (result["provider"], result["api_key"], result["model"]) == ("anthropic", "k-ant", "claude-a")
    assert result["keys"] == {"anthropic": "k-ant", "codex": "access"}
    assert result["models"] == {"anthropic": "claude-a", "codex": "gpt-5.5"}


def test_installer_sign_in_saves_the_renewal_token(tmp_path, monkeypatch):
    monkeypatch.setattr(auth, "CREDENTIALS_PATH", tmp_path / "credentials.json")
    monkeypatch.setattr(auth, "_codex_device_code_oauth", lambda: (_sign_in(), "renewal"))
    auth._cli_impl(["--write-codex-access-token", str(tmp_path / "token")])
    saved = auth.load_stored_credentials()
    assert saved["provider"] == "codex" and saved["refresh_token"] == "renewal"
    assert saved["keys"]["codex"] == (tmp_path / "token").read_text(encoding="utf-8")


@pytest.mark.parametrize("provider,expected", [
    ("openai", "k-oai"), ("anthropic", "k-ant"), ("groq", "k-groq"), ("mistral", "k-oai")])
def test_each_provider_gets_its_own_key(provider, expected):
    settings = load_settings(env={
        "NULLION_MODEL_PROVIDER": provider, "NULLION_MODEL": "m", "OPENAI_API_KEY": "k-oai",
        "ANTHROPIC_API_KEY": "k-ant", "GROQ_API_KEY": "k-groq"})
    assert settings.model.openai_api_key == expected


@pytest.mark.parametrize("extra,expected", [
    ({"OPENAI_API_KEY": "k-saved"}, "k-saved"), ({"OPENAI_API_KEY": "k-saved", "GEMINI_API_KEY": "k-own"}, "k-own"), ({}, "k-maps")])
def test_a_key_for_other_google_services_is_the_last_choice(extra, expected):
    settings = load_settings(env={"NULLION_MODEL_PROVIDER": "gemini", "NULLION_MODEL": "m", "GOOGLE_API_KEY": "k-maps", **extra})
    assert settings.model.openai_api_key == expected


def test_switching_keeps_the_key_that_only_the_settings_file_had(tmp_path, monkeypatch):
    settings = tmp_path / ".env"
    settings.write_text('NULLION_MODEL_PROVIDER="groq"\nNULLION_MODEL="llama"\nOPENAI_API_KEY="k-groq"\n')
    settings.chmod(0o600)
    monkeypatch.setenv("NULLION_ENV_FILE", str(settings))
    for name in ("NULLION_MODEL_PROVIDER", "NULLION_MODEL", "OPENAI_API_KEY", "NULLION_OPENAI_API_KEY"):
        monkeypatch.setenv(name, "")
    monkeypatch.setattr(auth, "CREDENTIALS_PATH", tmp_path / "credentials.json")
    monkeypatch.setattr(auth, "_pick_provider", lambda: {"id": "anthropic", "kind": "api_key"})
    monkeypatch.setattr(auth, "_collect_api_key",
                        lambda provider: {"provider": "anthropic", "api_key": "k-ant", "model": "claude-a"})
    auth._cli_impl([])
    saved = auth.load_stored_credentials()
    assert saved["provider"] == "anthropic"
    assert saved["keys"] == {"groq": "k-groq", "anthropic": "k-ant"}
    assert saved["models"] == {"groq": "llama", "anthropic": "claude-a"}


def test_self_hosted_endpoint_works_without_a_key():
    settings = load_settings(env={"NULLION_MODEL_PROVIDER": "custom", "NULLION_MODEL": "m",
                                  "NULLION_OPENAI_BASE_URL": "http://localhost:1/v1"})
    assert settings.model.openai_api_key is None
    client = model_clients.build_model_client_from_settings(settings)
    assert client.model == "m" and client.provider == "custom"


@pytest.mark.parametrize("model,limit", [("claude-newest", 16000), ("claude-haiku-4-5", 8192), ("claude-3-haiku", 4096)])
def test_claude_answer_limit_leaves_room_for_thinking(model, limit):
    assert model_clients._anthropic_default_max_tokens(model) == limit


def test_skill_pack_address_without_a_branch_uses_the_default_branch(tmp_path, monkeypatch):
    requested = []

    def open_url(url, timeout):
        requested.append(getattr(url, "full_url", url))
        raise OSError("stop")

    monkeypatch.setattr("nullion.skill_pack_installer.urlopen", open_url)
    with pytest.raises(Exception):
        _install_github_archive_source(_parse_github_repo_url("https://github.com/owner/repo"), tmp_path / "pack")
    assert requested[0].endswith("/zip/HEAD")
