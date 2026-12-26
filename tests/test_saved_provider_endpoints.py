"""Saved endpoints belong to providers, independently of the active selection."""
import copy
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from hypothesis import given, settings, strategies as st
from pytest import MonkeyPatch

from nullion.config import load_settings
from nullion.credential_store import stored_provider_base_url


@settings(max_examples=30)
@given(owner=st.sampled_from(("custom", "other")), selected=st.sampled_from(("custom", "other", "")),
       saved=st.one_of(st.none(), st.integers(), st.text(max_size=60)))
def test_endpoint_lookup_preserves_ownership_and_malformed_values(owner, selected, saved):
    credentials = {"provider": owner, "base_url": "https://legacy.example/v1", "base_urls": {"custom": saved}}
    before = copy.deepcopy(credentials)
    expected = saved.strip() if selected == "custom" and isinstance(saved, str) and saved.strip() else None
    if expected is None and selected == owner:
        expected = credentials["base_url"]
    assert stored_provider_base_url(credentials, selected) == expected
    assert credentials == before


@given(selected=st.sampled_from(("custom", "openai")), keyed=st.booleans())
def test_settings_resolve_saved_endpoint_without_changing_saved_default(selected, keyed):
    stored = {"provider": "openai", "model": "original-model", "api_key": "sk-original",
              "keys": {"openai": "sk-original", "custom": "local-key"},
              "models": {"openai": "original-model", "custom": "local-model"},
              "base_urls": {"custom": "http://127.0.0.1:1234/v1"}}
    if not keyed:
        stored["keys"].pop("custom")
    before = copy.deepcopy(stored)
    with TemporaryDirectory() as directory, MonkeyPatch.context() as monkeypatch, patch.dict(os.environ, {}, clear=True):
        monkeypatch.setattr("nullion.auth.load_stored_credentials", lambda: stored)
        env = Path(directory) / ".env"
        env.write_text('NULLION_MODEL_PROVIDER="' + selected + '"\n')
        env.chmod(0o600)
        model = load_settings(env_path=env).model
        assert model.provider == selected
        assert model.openai_model == stored["models"][selected]
        assert model.openai_api_key == stored["keys"].get(selected)
        assert model.openai_base_url == (stored["base_urls"]["custom"] if selected == "custom" else None)
        assert stored == before
