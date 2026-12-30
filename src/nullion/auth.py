"""nullion auth — interactive credential setup.

Stores credentials encrypted in ~/.nullion/runtime.db.
Run: uv run nullion-auth   (from the project directory)
"""
from __future__ import annotations

from nullion.runtime_home import default_credentials_path as _default_credentials_path
import base64
import getpass
import hashlib
import http.server
import argparse
import contextlib
import json
import os
import secrets
import socket
import sys
import threading
import time
import urllib.parse
import urllib.request
import webbrowser
from copy import deepcopy
from functools import lru_cache
from pathlib import Path
from typing import Any, TypedDict

from nullion.entrypoint_guard import run_user_facing_entrypoint
from langgraph.graph import END, START, StateGraph

import httpx
from nullion.credential_store import (
    load_encrypted_credentials,
    migrate_credentials_json_to_db,
    save_encrypted_credentials,
)

CREDENTIALS_PATH = _default_credentials_path()
_DEFAULT_CREDENTIALS_PATH = CREDENTIALS_PATH


def _credentials_path() -> Path:
    if CREDENTIALS_PATH != _DEFAULT_CREDENTIALS_PATH:
        return CREDENTIALS_PATH
    return _default_credentials_path()

# ── Provider menu ─────────────────────────────────────────────────────────────

_OAUTH_PROVIDERS = [
    {
        "id": "openrouter",
        "label": "OpenRouter  (GPT, Gemini, Llama, Claude & 100+ models)",
        "kind": "oauth",
    },
    {
        "id": "codex",
        "label": "ChatGPT / OpenAI Codex  (your chatgpt.com account)",
        "kind": "oauth",
    },
]

_APIKEY_PROVIDERS = [
    {
        "id": "openai",
        "label": "OpenAI  [recommended]",
        "base_url": None,
        "default_model": "gpt-5.5",
        "key_hint": "sk-...",
    },
    {
        "id": "anthropic",
        "label": "Anthropic",
        "base_url": "https://api.anthropic.com/v1",
        "default_model": "claude-opus-4-6",
        "key_hint": "sk-ant-...",
    },
    {
        "id": "gemini",
        "label": "Google Gemini",
        "base_url": "https://generativelanguage.googleapis.com/v1beta/openai/",
        "default_model": "models/gemini-3.8-flash",
        "key_hint": "AIza...",
    },
    {
        "id": "openrouter",
        "label": "OpenRouter  (API key)",
        "base_url": "https://openrouter.ai/api/v1",
        "default_model": "openai/gpt-5.5",
        "key_hint": "sk-or-v1-...",
    },
    {
        "id": "ollama",
        "label": "Ollama local  (OpenAI-compatible endpoint)",
        "base_url": "http://127.0.0.1:11434/v1",
        "default_model": "llama3.3",
        "key_hint": "local endpoint; any non-empty key works",
        "optional_key": True,
    },
    {
        "id": "groq",
        "label": "Groq",
        "base_url": "https://api.groq.com/openai/v1",
        "default_model": "openai/gpt-oss-120b",
        "key_hint": "gsk_...",
    },
    {
        "id": "mistral",
        "label": "Mistral",
        "base_url": "https://api.mistral.ai/v1",
        "default_model": "mistral-large-latest",
        "key_hint": "...",
    },
    {
        "id": "deepseek",
        "label": "DeepSeek",
        "base_url": "https://api.deepseek.com/v1",
        "default_model": "deepseek-flash",
        "key_hint": "sk-...",
    },
    {
        "id": "xai",
        "label": "xAI",
        "base_url": "https://api.x.ai/v1",
        "default_model": "grok-4.7",
        "key_hint": "xai-...",
    },
    {
        "id": "together",
        "label": "Together AI",
        "base_url": "https://api.together.xyz/v1",
        "default_model": "zai-org/GLM-5.3",
        "key_hint": "...",
    },
    {
        "id": "custom",
        "label": "Custom / self-hosted  (vLLM, LM Studio, LiteLLM, …)",
        "base_url": None,
        "default_model": None,
        "key_hint": None,
    },
]


# ── UI helpers ─────────────────────────────────────────────────────────────────

def _banner() -> None:
    print()
    print("  Nullion — LLM provider setup")
    print("  ─────────────────────────────")
    print()


def _prompt(label: str, default: str | None = None, secret: bool = False) -> str:
    suffix = f" [{default}]" if default else ""
    prompt_str = f"  {label}{suffix}: "
    while True:
        value = (getpass.getpass(prompt_str) if secret else input(prompt_str)).strip()
        if value:
            return value
        if default is not None:
            return default
        print("  (required)")


def _pick_provider() -> dict[str, Any]:
    print("  ── Browser login (no API key needed)  ────────────────")
    for i, p in enumerate(_OAUTH_PROVIDERS, 1):
        print(f"    {i}. {p['label']}")
    print()
    offset = len(_OAUTH_PROVIDERS)
    print("  ── API key  ──────────────────────────────────────────")
    for i, p in enumerate(_APIKEY_PROVIDERS, offset + 1):
        print(f"    {i}. {p['label']}")
    print()
    total = offset + len(_APIKEY_PROVIDERS)
    while True:
        raw = input(f"  Your choice [1-{total}]: ").strip()
        try:
            idx = int(raw)
            if 1 <= idx <= offset:
                return {"kind": "oauth", **_OAUTH_PROVIDERS[idx - 1]}
            if offset < idx <= total:
                return {"kind": "api_key", **_APIKEY_PROVIDERS[idx - offset - 1]}
        except ValueError:
            pass
        print(f"  Please enter a number between 1 and {total}.")


# ── Codex device-code OAuth ───────────────────────────────────────────────────

_CODEX_CLIENT_ID = "app_EMoamEEZ73f0CkXaXp7hrann"
_CODEX_ISSUER = "https://auth.openai.com"
_CODEX_VERIFY_URL = "https://auth.openai.com/codex/device"
_CODEX_BASE_URL = "https://api.openai.com/v1"


def _codex_device_code_oauth() -> tuple[str, str]:
    """Device-code OAuth for ChatGPT / OpenAI Codex. Returns (access_token, refresh_token)."""
    with httpx.Client(timeout=httpx.Timeout(15.0)) as client:
        try:
            resp = client.post(
                f"{_CODEX_ISSUER}/api/accounts/deviceauth/usercode",
                json={"client_id": _CODEX_CLIENT_ID},
                headers={"Content-Type": "application/json"},
            )
        except Exception as exc:
            print(f"  Failed to contact OpenAI: {exc}")
            sys.exit(1)

        if resp.status_code != 200:
            print(f"  OpenAI device auth returned HTTP {resp.status_code}.")
            print("  To use OpenAI directly, choose the OpenAI API key option instead.")
            sys.exit(1)

        device_data = resp.json()
        user_code = device_data.get("user_code", "")
        device_auth_id = device_data.get("device_auth_id", "")
        poll_interval = max(3, int(device_data.get("interval", 5)))

        if not user_code or not device_auth_id:
            print("  Unexpected response from OpenAI (missing user_code or device_auth_id).")
            sys.exit(1)

        print()
        print(f"  1. Open: {_CODEX_VERIFY_URL}")
        print(f"  2. Enter code: \033[1m{user_code}\033[0m")
        print()

        if not webbrowser.open(_CODEX_VERIFY_URL):
            print("  (Browser did not open automatically — visit the URL above)")

        print("  Waiting for you to approve… (Ctrl+C to cancel)")

        deadline = time.monotonic() + 15 * 60
        code_resp = None
        while time.monotonic() < deadline:
            time.sleep(poll_interval)
            try:
                poll = client.post(
                    f"{_CODEX_ISSUER}/api/accounts/deviceauth/token",
                    json={"device_auth_id": device_auth_id, "user_code": user_code},
                    headers={"Content-Type": "application/json"},
                )
            except Exception as exc:
                print(f"  Poll error: {exc}")
                sys.exit(1)

            if poll.status_code == 200:
                code_resp = poll.json()
                break
            if poll.status_code in (403, 404):
                continue
            print(f"  Unexpected poll status {poll.status_code}.")
            sys.exit(1)

        if code_resp is None:
            print("  Timed out after 15 minutes.")
            sys.exit(1)

        authorization_code = code_resp.get("authorization_code", "")
        code_verifier = code_resp.get("code_verifier", "")
        redirect_uri = f"{_CODEX_ISSUER}/deviceauth/callback"

        if not authorization_code or not code_verifier:
            print("  Device auth response missing authorization_code or code_verifier.")
            sys.exit(1)

        try:
            token_resp = client.post(
                f"{_CODEX_ISSUER}/oauth/token",
                data={
                    "grant_type": "authorization_code",
                    "code": authorization_code,
                    "redirect_uri": redirect_uri,
                    "client_id": _CODEX_CLIENT_ID,
                    "code_verifier": code_verifier,
                },
                headers={"Content-Type": "application/x-www-form-urlencoded"},
            )
        except Exception as exc:
            print(f"  Token exchange failed: {exc}")
            sys.exit(1)

        if token_resp.status_code != 200:
            print(f"  Token exchange returned HTTP {token_resp.status_code}.")
            sys.exit(1)

        tokens = token_resp.json()
        access_token = tokens.get("access_token", "")
        refresh_token = tokens.get("refresh_token", "")

        if not access_token:
            print("  OpenAI did not return an access_token.")
            sys.exit(1)

        return access_token, refresh_token


# ── OpenRouter OAuth ───────────────────────────────────────────────────────────

def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("localhost", 0))
        return s.getsockname()[1]


def _openrouter_oauth() -> str:
    """Browser OAuth for OpenRouter. Returns an API key."""
    port = _free_port()
    callback_url = f"http://localhost:{port}/callback"
    # OpenRouter requires PKCE. The verifier never appears in a URL.
    code_verifier = secrets.token_urlsafe(32)
    code_challenge = base64.urlsafe_b64encode(
        hashlib.sha256(code_verifier.encode()).digest()).rstrip(b"=").decode()
    auth_url = "https://openrouter.ai/auth?" + urllib.parse.urlencode({
        "callback_url": callback_url,
        "code_challenge": code_challenge,
        "code_challenge_method": "S256",
    })

    result: dict[str, Any] = {}
    event = threading.Event()

    class _Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            parsed = urllib.parse.urlparse(self.path)
            params = urllib.parse.parse_qs(parsed.query)
            code = (params.get("code") or [""])[0]
            if code:
                result["code"] = code
                body = b"<html><body style='font-family:sans-serif;padding:2em'><h2>Done! Return to your terminal.</h2></body></html>"
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(400)
                self.end_headers()
            event.set()

        def log_message(self, *args: Any) -> None:
            pass

    server = http.server.HTTPServer(("localhost", port), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    print()
    print("  Opening your browser…")
    if not webbrowser.open(auth_url):
        print(f"  Could not open browser automatically. Visit:")
        print(f"  {auth_url}")
    print("  Waiting for login to complete…")

    if not event.wait(timeout=300):
        server.shutdown()
        print("  Timed out after 5 minutes.")
        sys.exit(1)

    server.shutdown()
    code = result.get("code", "")
    if not code:
        print("  No auth code received.")
        sys.exit(1)

    # Exchange code for API key
    print("  Exchanging code for API key…")
    req = urllib.request.Request(
        "https://openrouter.ai/api/v1/auth/keys",
        data=json.dumps({
            "code": code, "code_verifier": code_verifier, "code_challenge_method": "S256",
        }).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            payload = json.loads(resp.read())
    except Exception as exc:
        print(f"  Failed to exchange code: {exc}")
        sys.exit(1)

    api_key = payload.get("key", "")
    if not api_key:
        print("  OpenRouter did not return an API key.")
        sys.exit(1)

    return api_key


# ── API key flow ───────────────────────────────────────────────────────────────

def _collect_api_key(provider: dict[str, Any]) -> dict[str, Any]:
    print()
    creds: dict[str, Any] = {"provider": provider["id"]}

    if provider["id"] == "custom":
        creds["base_url"] = _prompt("Base URL (e.g. http://localhost:11434/v1)")
        creds["model"] = _prompt("Model name")
        use_key = input("  API key required? [y/N]: ").strip().lower()
        creds["api_key"] = _prompt("API key", secret=True) if use_key in {"y", "yes"} else "none"
    else:
        if provider.get("key_hint"):
            print(f"  hint: {provider['key_hint']}")
        if provider.get("optional_key"):
            use_key = input("  API key required? [y/N]: ").strip().lower()
            creds["api_key"] = _prompt("API key", secret=True) if use_key in {"y", "yes"} else "ollama-local"
        else:
            creds["api_key"] = _prompt("API key", secret=True)
        if provider.get("base_url"):
            creds["base_url"] = provider["base_url"]
        creds["model"] = _prompt("Model", default=provider["default_model"])

    return creds


# ── Persistence ────────────────────────────────────────────────────────────────

def _save(creds: dict[str, Any], *, before: dict[str, Any]) -> None:
    save_encrypted_credentials(creds, before=before, db_path=_credentials_path().with_name("runtime.db"))


def codex_oauth_credentials() -> dict[str, Any]:
    access_token, refresh_token = _codex_device_code_oauth()
    return {
        "provider": "codex",
        "api_key": access_token,
        "refresh_token": refresh_token,
        "base_url": _CODEX_BASE_URL,
        "model": "gpt-5.5",
    }


class _AuthCredentialWorkflowState(TypedDict, total=False):
    mode: str
    provider: dict[str, Any]
    credentials: dict[str, Any]
    existing: dict[str, Any]
    saved_path: Path


def _auth_collect_credentials_node(state: _AuthCredentialWorkflowState) -> dict[str, object]:
    mode = str(state.get("mode") or "setup")
    provider = state.get("provider") or {}
    if mode == "reauth_codex":
        return {"credentials": codex_oauth_credentials()}
    if provider.get("kind") == "oauth" and provider.get("id") == "openrouter":
        return {
            "credentials": {
                "provider": "openrouter",
                "api_key": _openrouter_oauth(),
                "base_url": "https://openrouter.ai/api/v1",
                "model": "openai/gpt-5.5",
            }
        }
    if provider.get("kind") == "oauth" and provider.get("id") == "codex":
        return {"credentials": codex_oauth_credentials()}
    return {"credentials": _collect_api_key(provider)}


def _auth_merge_credentials_node(state: _AuthCredentialWorkflowState) -> dict[str, object]:
    existing = load_stored_credentials() or {}
    creds = merge_provider_credentials(
        existing, dict(state.get("credentials") or {}), activate=state.get("mode") != "reauth_codex")
    return {"credentials": creds, "existing": existing}


def merge_provider_credentials(existing: dict[str, Any], new: dict[str, Any], *, activate: bool) -> dict[str, Any]:
    """Add one provider's credentials and keep every other saved provider and setting.

    Without ``activate``, a renewed sign-in does not replace another provider that is in use.
    """
    from nullion.credential_store import chatgpt_account_id

    creds = dict(existing)
    provider = str(new["provider"])
    previous = str(existing.get("provider") or "").strip().lower()
    if previous == "openai" and chatgpt_account_id(existing.get("api_key")):
        previous = "codex"  # Older installers saved the ChatGPT sign-in this way.
    maps = {}
    for name, legacy in (("keys", "api_key"), ("models", "model"), ("base_urls", "base_url")):
        saved = existing.get(name)
        maps[name] = saved = dict(saved) if isinstance(saved, dict) else {}
        # The single fields belong to the provider that was in use.
        if previous and existing.get(legacy):
            saved.setdefault(previous, existing[legacy])
    maps["keys"][provider] = new["api_key"]
    if activate:
        maps["models"][provider] = new["model"]
    else:
        maps["models"].setdefault(provider, new["model"])
    if new.get("base_url"):
        maps["base_urls"][provider] = new["base_url"]
    elif activate:
        maps["base_urls"].pop(provider, None)
    creds.update({name: value for name, value in maps.items() if value})
    if new.get("refresh_token"):
        creds["refresh_token"] = new["refresh_token"]
    if activate or previous in {"", provider}:
        creds.update(provider=provider, api_key=new["api_key"],
                     model=str(maps["models"][provider]).split(",", 1)[0].strip())
        if new.get("base_url"):
            creds["base_url"] = new["base_url"]
        else:
            creds.pop("base_url", None)
    return creds


def _auth_save_credentials_node(state: _AuthCredentialWorkflowState) -> dict[str, object]:
    _save(dict(state.get("credentials") or {}), before=state.get("existing") or {})
    return {"saved_path": _credentials_path().with_name("runtime.db")}


@lru_cache(maxsize=1)
def _compiled_auth_credential_workflow_graph():
    graph = StateGraph(_AuthCredentialWorkflowState)
    graph.add_node("collect", _auth_collect_credentials_node)
    graph.add_node("merge", _auth_merge_credentials_node)
    graph.add_node("save", _auth_save_credentials_node)
    graph.add_edge(START, "collect")
    graph.add_edge("collect", "merge")
    graph.add_edge("merge", "save")
    graph.add_edge("save", END)
    return graph.compile()


def save_credentials_for_provider(provider: dict[str, Any]) -> Path:
    final_state = _compiled_auth_credential_workflow_graph().invoke(
        {"mode": "setup", "provider": provider},
        config={"configurable": {"thread_id": f"auth-setup:{provider.get('id', 'unknown')}"}},
    )
    return final_state.get("saved_path") or _credentials_path().with_name("runtime.db")


def _keep_provider_from_env_file() -> None:
    """Save the provider that the settings file names under its own name, before another one replaces it there."""
    from nullion.admin_settings import env_path
    from nullion.config import load_env_file_into_environ
    from nullion.live_model import keep_active_key

    path = env_path()
    if not path.exists():
        return
    values = load_env_file_into_environ(path, override=True)
    provider = str(values.get("NULLION_MODEL_PROVIDER") or "").strip().lower()
    if not provider:
        return
    saved_creds = load_stored_credentials() or {}
    creds = deepcopy(saved_creds)
    keep_active_key(creds)
    for name, value in (("models", values.get("NULLION_MODEL")),
                        ("base_urls", values.get("NULLION_OPENAI_BASE_URL") or values.get("OPENAI_BASE_URL"))):
        if value:
            saved = creds.get(name)
            creds[name] = {provider: value, **(saved if isinstance(saved, dict) else {})}
    _save(creds, before=saved_creds)


def _use_saved_provider_in_env_file() -> None:
    """The settings file wins over the saved credentials, so it must name the same provider."""
    from nullion.admin_settings import env_path, write_env_updates
    from nullion.config import read_env_file_values
    from nullion.live_model import key_variables

    path = env_path()
    if not path.exists() or not read_env_file_values(path).get("NULLION_MODEL_PROVIDER"):
        return
    creds = load_stored_credentials() or {}
    provider = str(creds["provider"])
    key = creds.get("api_key")
    write_env_updates(path, {
        "NULLION_MODEL_PROVIDER": provider, "NULLION_MODEL": str(creds["model"]),
        "NULLION_OPENAI_BASE_URL": str(creds.get("base_url") or ""), "OPENAI_BASE_URL": "",
        **key_variables(provider, None if key == "none" else key, switched=True),
    })


def reauthenticate_codex_oauth() -> Path:
    final_state = _compiled_auth_credential_workflow_graph().invoke(
        {"mode": "reauth_codex", "provider": {"id": "codex", "kind": "oauth"}},
        config={"configurable": {"thread_id": "auth-reauth:codex"}},
    )
    saved_path = final_state.get("saved_path") or _credentials_path().with_name("runtime.db")
    print()
    print(f"  Saved Codex OAuth credentials to {saved_path}")
    print()
    return saved_path


def load_stored_credentials() -> dict[str, Any] | None:
    credentials_path = _credentials_path()
    if not credentials_path.exists():
        from nullion.runtime_config import _load_credentials

        return _load_credentials(credentials_path, strict=True) or None
    # Existing installations prefer the encrypted row to an older JSON export.
    stored = load_encrypted_credentials(db_path=credentials_path.with_name("runtime.db"))
    if stored:
        return stored
    return migrate_credentials_json_to_db(credentials_path, db_path=credentials_path.with_name("runtime.db"))


# ── CLI entry point ────────────────────────────────────────────────────────────

def _check_key_before_sign_in() -> None:
    """A sign-in in the browser is lost when it can't be saved afterwards."""
    from nullion.credential_store import _cipher_for
    from nullion.secure_storage import KeyStorageError

    try:
        _cipher_for(_credentials_path().with_name("runtime.db"))
    except KeyStorageError as exc:
        print(f"  {exc}\n  You are not signed in yet. Run this again afterwards.", file=sys.stderr)
        sys.exit(1)


def cli(argv: list[str] | None = None) -> None:
    return run_user_facing_entrypoint(lambda: _cli_impl(argv))


def _cli_impl(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="nullion-auth")
    parser.add_argument("--reauth", choices=("codex",), help="Re-authenticate an existing OAuth provider and exit")
    parser.add_argument(
        "--print-codex-access-token",
        action="store_true",
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        "--write-codex-access-token",
        metavar="PATH",
        help=argparse.SUPPRESS,
    )
    args = parser.parse_args(argv)
    if args.print_codex_access_token:
        with contextlib.redirect_stdout(sys.stderr):
            creds = codex_oauth_credentials()
        print(creds["api_key"])
        return
    _check_key_before_sign_in()
    if args.write_codex_access_token:
        creds = codex_oauth_credentials()
        # The access token alone stops working within days. The saved sign-in renews itself.
        saved_creds = load_stored_credentials() or {}
        _save(merge_provider_credentials(saved_creds, creds, activate=True), before=saved_creds)
        token_path = Path(args.write_codex_access_token)
        # Private before the key is in it. The installer may already have made the empty file.
        with open(os.open(token_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w", encoding="utf-8") as stream:
            token_path.chmod(0o600)
            stream.write(str(creds["api_key"]))
        return

    if args.reauth == "codex":
        try:
            _banner()
            reauthenticate_codex_oauth()
            return
        except KeyboardInterrupt:
            print()
            print("  Cancelled.")
            sys.exit(0)

    try:
        _banner()
        chosen = _pick_provider()
        _keep_provider_from_env_file()
        saved_path = save_credentials_for_provider(chosen)
        _use_saved_provider_in_env_file()
        print()
        print(f"  Saved to {saved_path}")
        print()
        print("  Restart Nullion to use it:")
        print("    nullion restart")
        print()
    except KeyboardInterrupt:
        print()
        print("  Cancelled.")
        sys.exit(0)


if __name__ == "__main__":
    cli()
