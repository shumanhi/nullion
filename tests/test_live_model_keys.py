"""Where a key is kept when another model is chosen."""
import pytest

from nullion.live_model import keep_active_key, key_variables


@pytest.fixture
def shared(monkeypatch):
    def use(provider, key, address=""):
        for name in ("NULLION_OPENAI_API_KEY", "OPENAI_API_KEY", "OPENAI_BASE_URL"):
            monkeypatch.setenv(name, key if name.endswith("KEY") else "")
        monkeypatch.setenv("NULLION_MODEL_PROVIDER", provider)
        monkeypatch.setenv("NULLION_OPENAI_BASE_URL", address)
    return use


@pytest.mark.parametrize("provider,key,address,stored,expected", [
    ("codex", "sk-a", "", {}, {"openai": "sk-a"}),
    ("codex", "sk-a", "https://api.openai.com/v1", {}, {"openai": "sk-a"}),
    ("codex", "sk-a", "https://other.example/v1", {}, {}),  # Nobody knows whose key this is.
    ("codex", "sk-a", "", {"openai": "sk-b"}, {"openai": "sk-b"}),  # The shared one is not in use.
    ("groq", "gsk-a", "", {"groq": "gsk-b", "openai": "sk-b"}, {"groq": "gsk-a", "openai": "sk-b"}),
    ("openai", "not-a-key", "", {"openai": "sk-b"}, {"openai": "sk-b"}),
    ("openai", "", "", {"openai": "sk-b"}, {"openai": "sk-b"}),
    ("", "sk-a", "", {}, {}),
])
def test_a_key_is_kept_under_its_own_provider(shared, provider, key, address, stored, expected):
    shared(provider, key, address)
    credentials = {"keys": stored} if stored else {}
    keep_active_key(credentials)
    assert credentials.get("keys", {}) == expected


@pytest.mark.parametrize("switched", [True, False])
def test_the_sign_in_never_becomes_a_shared_key(switched):
    cleared = {"NULLION_OPENAI_API_KEY": "", "OPENAI_API_KEY": ""}
    assert key_variables("codex", "a.b.c", switched=switched) == (cleared if switched else {})
    # A key that only its own variable has is not cleared.
    assert key_variables("anthropic", None, switched=switched) == (cleared if switched else {})
    assert key_variables("anthropic", "k", switched=switched) == {"NULLION_OPENAI_API_KEY": "k", "ANTHROPIC_API_KEY": "k"}
