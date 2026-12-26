"""An OpenAI key never becomes a Codex sign-in unless it is a ChatGPT token."""
from __future__ import annotations

import base64
import json

import pytest
from hypothesis import given, strategies as st

from nullion import model_clients
from nullion.config import load_settings, provider_environment
from nullion.credential_store import openai_key_error, resolved_model_provider
from nullion.web_app import _model_provider_and_codex_token_for_config, _openai_key_configured

KEYS = st.text(st.characters(min_codepoint=33, max_codepoint=0x4FF), min_size=1).filter(
    lambda key: not key.startswith("sk-") and key.strip() and key != "none")


def chatgpt_token(account: str = "acct", **claims: object) -> str:
    body = json.dumps({"https://api.openai.com/auth": {"chatgpt_account_id": account}, **claims}).encode()
    return f"h.{base64.urlsafe_b64encode(body).decode().rstrip('=')}.s"


def settings_for(key: str, **extra: str):
    return load_settings(env={"NULLION_MODEL_PROVIDER": "openai", "NULLION_OPENAI_API_KEY": key,
                              "NULLION_MODEL": "m", **extra})


def forbid_codex(patch) -> None:
    def used(*_args, **_kwargs):
        raise AssertionError("the Codex sign-in was used")

    for name in ("_load_codex_auth_json_tokens", "_load_persisted_codex_tokens", "_refresh_codex_access_token"):
        patch.setattr(model_clients, name, used)


@given(KEYS, st.sampled_from(["", "https://api.openai.com/v1", "https://API.openai.com"]), st.booleans())
def test_wrong_key_is_reported_and_never_uses_a_saved_codex_sign_in(key, endpoint, saved_sign_in):
    extra = {"NULLION_OPENAI_BASE_URL": endpoint} if endpoint else {}
    if saved_sign_in:
        extra["NULLION_CODEX_REFRESH_TOKEN"] = "saved-refresh"
    settings = settings_for(key, **extra)
    assert settings.model.provider == "openai"
    with pytest.MonkeyPatch.context() as patch:
        forbid_codex(patch)
        with pytest.raises(model_clients.ModelClientConfigurationError) as caught:
            model_clients.build_model_client_from_settings(settings)
    assert str(caught.value) == openai_key_error("openai", key, endpoint)
    assert 'start with "sk-"' in str(caught.value)
    # The message is the same for every key, so it can never repeat one.
    assert str(caught.value) == openai_key_error("openai", "x")


@given(KEYS)
def test_own_endpoint_accepts_its_own_key_format(key):
    settings = settings_for(key, NULLION_OPENAI_BASE_URL="http://127.0.0.1:9/v1")
    with pytest.MonkeyPatch.context() as patch:
        forbid_codex(patch)
        patch.setattr(model_clients, "OpenAI", lambda **kwargs: kwargs)
        client = model_clients.build_model_client_from_settings(settings)
    assert client.client == {"api_key": settings.model.openai_api_key, "base_url": "http://127.0.0.1:9/v1"}


@given(st.text(min_size=1), st.sampled_from(["openai", " OpenAI "]), st.integers(min_value=0, max_value=2**40))
def test_saved_chatgpt_token_keeps_working_as_codex(account, provider, expiry):
    token = chatgpt_token(account, exp=expiry)
    assert resolved_model_provider(provider, token) == "codex"
    assert settings_for(token).model.provider == "codex"
    shown, connected = _model_provider_and_codex_token_for_config(provider, oai_key=token, creds={}, stored_keys={})
    assert (shown, bool(connected)) == ("codex", True)


@given(st.one_of(st.none(), st.text()), KEYS)
def test_other_providers_keep_their_own_key_rules(provider, key):
    if str(provider or "").strip().lower() == "openai":
        return
    assert resolved_model_provider(provider, key) == provider
    assert openai_key_error(provider, key) is None


@given(KEYS)
def test_settings_page_shows_a_wrong_key_as_openai_not_connected(key):
    with pytest.MonkeyPatch.context() as patch:
        for name in ("NULLION_CODEX_REFRESH_TOKEN", "CODEX_REFRESH_TOKEN", "OPENAI_BASE_URL", "NULLION_OPENAI_BASE_URL"):
            patch.delenv(name, raising=False)
        assert _model_provider_and_codex_token_for_config(
            "openai", oai_key=key, creds={}, stored_keys={}) == ("openai", "")
        assert not _openai_key_configured(key, provider="openai", creds={})
        assert _openai_key_configured(key, provider="openai", creds={"base_urls": {"openai": "http://127.0.0.1:9"}})
        assert _openai_key_configured("sk-" + key, provider="openai", creds={})


def test_switching_to_openai_with_a_wrong_saved_key_does_not_pick_codex():
    stored = {"provider": "codex", "api_key": chatgpt_token(), "refresh_token": "saved",
              "keys": {"codex": chatgpt_token(), "openai": "dummy"}}
    settings = load_settings(env=provider_environment("openai", "m", stored=stored, environ={}))
    assert (settings.model.provider, settings.model.openai_api_key) == ("openai", "dummy")


def test_chosen_codex_sign_in_still_builds(monkeypatch):
    token = chatgpt_token(exp=9_999_999_999)
    forbid_codex(monkeypatch)
    client = model_clients.build_model_client_from_settings(load_settings(env={
        "NULLION_MODEL_PROVIDER": "codex", "NULLION_OPENAI_API_KEY": token, "NULLION_MODEL": "m"}))
    assert isinstance(client, model_clients.CodexResponsesModelClient)
    assert client.account_id == "acct"


def signed_token(claims: dict) -> str:
    def part(value):
        return base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip("=")
    return f"{part({'alg': 'RS256', 'typ': 'JWT'})}.{part(claims)}.c2lnbmF0dXJl"


@given(st.dictionaries(st.text(max_size=8), st.text(max_size=8), max_size=4), st.booleans())
def test_openais_own_short_lived_token_is_accepted_and_never_becomes_codex(claims, saved_sign_in):
    token = signed_token(claims)
    settings = settings_for(token, **({"NULLION_CODEX_REFRESH_TOKEN": "saved-refresh"} if saved_sign_in else {}))
    assert settings.model.provider == "openai"
    with pytest.MonkeyPatch.context() as patch:
        forbid_codex(patch)
        patch.setattr(model_clients, "OpenAI", lambda **kwargs: kwargs)
        client = model_clients.build_model_client_from_settings(settings)
    assert client.client == {"api_key": token, "base_url": "https://api.openai.com/v1"}
    assert _openai_key_configured(token, provider="openai", creds={})


@pytest.mark.parametrize("key", ["a.b.c", "eyJhbGciOiJSUzI1NiJ9", "eyJhbGciOiJSUzI1NiJ9.x", "e30.e30.x", "W10.e30.x"])
def test_text_that_only_resembles_a_signed_token_is_still_reported(key):
    assert openai_key_error("openai", key)


@pytest.mark.parametrize("prefix", ["sk-", "sk-proj-", "sk-svcacct-", "sk-admin-"])
def test_every_openai_key_prefix_is_accepted(prefix):
    assert openai_key_error("openai", prefix + "neutral") is None
