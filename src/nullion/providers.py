"""Provider resolution for capability plugins."""

from __future__ import annotations

from nullion.connections import env_key_from_reference as _env_key_from_reference
from nullion.runtime_home import which_local_tool as _which_local_tool
import base64
import email
from email import policy
import html
import imaplib
import inspect
import json
import logging
import mimetypes
import os
from pathlib import Path
import re
import shlex
import shutil
import smtplib
import ssl
import subprocess
import sys
import tempfile
import textwrap
from email.utils import getaddresses
from functools import partial
from urllib.parse import quote, urlencode
import urllib.error
import urllib.request

from nullion.chat_backend import fetch_url_snapshot, search_web
from nullion.http_transport import close_http_error_response
from nullion.messaging_adapters import messaging_media_scratch_root


_GOOGLE_WORKSPACE_SCRIPT = Path(
    os.environ.get(
        "NULLION_GOOGLE_WORKSPACE_SCRIPT",
        str(Path.home() / ".nullion" / "providers" / "google-workspace" / "google_api.py"),
    )
)


_MEDIA_COMMAND_TIMEOUT_SECONDS = int(os.environ.get("NULLION_MEDIA_COMMAND_TIMEOUT_SECONDS", "120"))


def _read_credentials_json() -> dict[str, object]:
    try:
        from nullion.credential_store import migrate_credentials_json_to_db

        path = Path.home() / ".nullion" / "credentials.json"
        payload = migrate_credentials_json_to_db(path, db_path=path.with_name("runtime.db"))
        if isinstance(payload, dict):
            return payload
    except Exception:
        pass
    return {}


def _media_capability_disabled(enabled_env: str) -> bool:
    enabled = os.environ.get(enabled_env)
    return enabled is not None and enabled.strip().lower() in {"0", "false", "no", "off"}


def _media_model_selection(provider_env: str, model_env: str, enabled_env: str) -> tuple[str, str] | None:
    if _media_capability_disabled(enabled_env):
        return None
    provider = os.environ.get(provider_env, "").strip()
    model = os.environ.get(model_env, "").strip()
    if provider and model:
        return provider, model
    return None


def _provider_key_for_media(provider: str) -> str:
    provider_l = provider.strip().lower()
    media_env_names = {
        "anthropic": ("NULLION_MEDIA_ANTHROPIC_API_KEY",),
        "openai": ("NULLION_MEDIA_OPENAI_API_KEY",),
        "openrouter": ("NULLION_MEDIA_OPENROUTER_API_KEY",),
        "gemini": ("NULLION_MEDIA_GEMINI_API_KEY",),
        "groq": ("NULLION_MEDIA_GROQ_API_KEY",),
        "mistral": ("NULLION_MEDIA_MISTRAL_API_KEY",),
        "deepseek": ("NULLION_MEDIA_DEEPSEEK_API_KEY",),
        "xai": ("NULLION_MEDIA_XAI_API_KEY",),
        "together": ("NULLION_MEDIA_TOGETHER_API_KEY",),
        "custom": ("NULLION_MEDIA_CUSTOM_API_KEY",),
    }
    for env_name in media_env_names.get(provider_l, ()):
        media_key = os.environ.get(env_name, "").strip()
        if media_key:
            return media_key
    if provider_l == "anthropic":
        env_key = os.environ.get("ANTHROPIC_API_KEY", "").strip()
    else:
        provider_env_names = {
            "openrouter": ("NULLION_OPENROUTER_API_KEY", "OPENROUTER_API_KEY"),
            "gemini": ("NULLION_GEMINI_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY"),
            "groq": ("NULLION_GROQ_API_KEY", "GROQ_API_KEY"),
            "mistral": ("NULLION_MISTRAL_API_KEY", "MISTRAL_API_KEY"),
            "deepseek": ("NULLION_DEEPSEEK_API_KEY", "DEEPSEEK_API_KEY"),
            "xai": ("NULLION_XAI_API_KEY", "XAI_API_KEY"),
            "together": ("NULLION_TOGETHER_API_KEY", "TOGETHER_API_KEY"),
            "openai": ("NULLION_OPENAI_API_KEY", "OPENAI_API_KEY"),
        }
        env_key = ""
        for env_name in provider_env_names.get(provider_l, ("OPENAI_API_KEY", "NULLION_OPENAI_API_KEY")):
            env_key = os.environ.get(env_name, "").strip()
            if env_key:
                break
    if env_key:
        return env_key
    creds = _read_credentials_json()
    keys = creds.get("keys")
    if isinstance(keys, dict):
        key = keys.get(provider_l) or keys.get(provider)
        if isinstance(key, str) and key.strip():
            return key.strip()
    if creds.get("provider") == provider and isinstance(creds.get("api_key"), str):
        return str(creds.get("api_key") or "").strip()
    return ""


def _media_settings_for_model(provider: str, model: str):
    from nullion.config import load_settings, provider_environment

    env = provider_environment(provider, model, api_key=_provider_key_for_media(provider),
                               stored=_read_credentials_json() or {})
    if provider.strip().lower() == "custom":
        custom_base_url = os.environ.get("NULLION_MEDIA_CUSTOM_BASE_URL", "").strip()
        if custom_base_url:
            env["NULLION_OPENAI_BASE_URL"] = custom_base_url
    return load_settings(env=env)


def _whisper_cpp_model_path() -> Path:
    return Path.home() / ".nullion" / "models" / "ggml-base.en.bin"


def _first_env(*names: str) -> str:
    for name in names:
        value = os.environ.get(name, "").strip()
        if value:
            return value
    return ""


def _require_env(*names: str, provider_name: str) -> str:
    value = _first_env(*names)
    if value:
        return value
    labels = " or ".join(names)
    raise RuntimeError(f"{provider_name} requires {labels}")


def _request_json(
    url: str,
    *,
    method: str = "GET",
    headers: dict[str, str] | None = None,
    payload: dict[str, object] | None = None,
    timeout_seconds: float = 20,
) -> dict[str, object]:
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    request_headers = dict(headers or {})
    if payload is not None:
        request_headers.setdefault("Content-Type", "application/json")
    request = urllib.request.Request(url, data=data, headers=request_headers, method=method)
    with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
        body = response.read(1_000_000).decode("utf-8", "ignore")
    parsed = json.loads(body)
    if not isinstance(parsed, dict):
        raise RuntimeError("search provider returned non-object JSON payload")
    return parsed


def _clamped_limit(limit: int, *, max_limit: int = 20) -> int:
    return max(1, min(int(limit), max_limit))


def _result(title: object, url: object, snippet: object = "") -> dict[str, object] | None:
    if not isinstance(title, str) or not title.strip():
        return None
    if not isinstance(url, str) or not url.strip():
        return None
    item: dict[str, object] = {
        "title": title.strip(),
        "url": url.strip(),
        "snippet": snippet.strip() if isinstance(snippet, str) else "",
    }
    return item


_BRAVE_SEARCH_URL = "https://api.search.brave.com/res/v1/web/search"
_GOOGLE_SEARCH_URL = "https://www.googleapis.com/customsearch/v1"
_PERPLEXITY_SEARCH_URL = "https://api.perplexity.ai/search"
_INSTANT_SEARCH_URL = "https://api.duckduckgo.com/"


def _provider_timeout():
    """Leave half of the search's time for the free engines, in case the provider stalls."""
    from nullion.public_search_batch import search_timeout

    return search_timeout(attempts=2)


def _brave_web_search(query: str, limit: int) -> list[dict[str, object]]:
    api_key = _require_env(
        "NULLION_BRAVE_SEARCH_API_KEY",
        "BRAVE_SEARCH_API_KEY",
        provider_name="brave_search_provider",
    )
    count = _clamped_limit(limit)
    payload = _request_json(
        _BRAVE_SEARCH_URL + "?"
        + urlencode({"q": query, "count": str(count)}),
        headers={
            "Accept": "application/json",
            "X-Subscription-Token": api_key,
        },
        timeout_seconds=_provider_timeout(),
    )
    from nullion.provider_payloads import BraveResults, BraveHit, project_search_response

    return project_search_response(payload, envelope=BraveResults, hit=BraveHit, limit=count)


def _google_custom_search(query: str, limit: int) -> list[dict[str, object]]:
    api_key = _require_env(
        "NULLION_GOOGLE_SEARCH_API_KEY",
        "GOOGLE_SEARCH_API_KEY",
        provider_name="google_custom_search_provider",
    )
    cx = _require_env(
        "NULLION_GOOGLE_SEARCH_CX",
        "GOOGLE_SEARCH_CX",
        provider_name="google_custom_search_provider",
    )
    count = _clamped_limit(limit, max_limit=10)
    payload = _request_json(
        _GOOGLE_SEARCH_URL + "?"
        + urlencode({"key": api_key, "cx": cx, "q": query, "num": str(count)}),
        headers={"Accept": "application/json"},
        timeout_seconds=_provider_timeout(),
    )
    from nullion.provider_payloads import GoogleResults, GoogleHit, project_search_response

    return project_search_response(payload, envelope=GoogleResults, hit=GoogleHit, limit=count)


def _perplexity_search(query: str, limit: int) -> list[dict[str, object]]:
    api_key = _require_env(
        "NULLION_PERPLEXITY_API_KEY",
        "PERPLEXITY_API_KEY",
        provider_name="perplexity_search_provider",
    )
    count = _clamped_limit(limit)
    payload = _request_json(
        _PERPLEXITY_SEARCH_URL,
        method="POST",
        headers={
            "Accept": "application/json",
            "Authorization": f"Bearer {api_key}",
        },
        payload={
            "query": query,
            "max_results": count,
            "max_tokens_per_page": 1024,
        },
        timeout_seconds=_provider_timeout(),
    )
    from nullion.provider_payloads import SearchResults, DatedHit, project_search_response

    return project_search_response(payload, envelope=SearchResults, hit=DatedHit, limit=count)


def _duckduckgo_instant_answer_search(query: str, limit: int) -> list[dict[str, object]]:
    count = _clamped_limit(limit)
    payload = _request_json(
        _INSTANT_SEARCH_URL + "?"
        + urlencode({"q": query, "format": "json", "no_redirect": "1", "no_html": "1"}),
        headers={"Accept": "application/json"},
    )
    results: list[dict[str, object]] = []
    abstract = _result(
        payload.get("Heading") or query,
        payload.get("AbstractURL"),
        payload.get("AbstractText"),
    )
    if abstract is not None:
        results.append(abstract)

    def collect_topics(topics: object) -> None:
        if not isinstance(topics, list):
            return
        for topic in topics:
            if len(results) >= count:
                return
            if not isinstance(topic, dict):
                continue
            if isinstance(topic.get("Topics"), list):
                collect_topics(topic.get("Topics"))
                continue
            item = _result(topic.get("Text"), topic.get("FirstURL"), topic.get("Text"))
            if item is not None:
                results.append(item)

    collect_topics(payload.get("RelatedTopics"))
    return results[:count]


def _run_media_command_template(
    template: str,
    *,
    substitutions: dict[str, str],
    timeout_seconds: int = _MEDIA_COMMAND_TIMEOUT_SECONDS,
) -> subprocess.CompletedProcess[str]:
    try:
        command = template.format(
            **{key: shlex.quote(value) for key, value in substitutions.items()}
        )
    except KeyError as exc:
        missing = exc.args[0]
        raise RuntimeError(f"media provider command template is missing placeholder: {missing}") from exc
    argv = shlex.split(command)
    if not argv:
        raise RuntimeError("media provider command template is empty")
    executable = argv[0]
    if Path(executable).name == executable and shutil.which(executable) is None:
        raise RuntimeError(f"media provider executable not found: {executable}")
    completed = subprocess.run(
        argv,
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout_seconds,
    )
    if completed.returncode != 0:
        failure_output = (completed.stderr or completed.stdout).strip() or "media provider command failed"
        raise RuntimeError(failure_output)
    return completed


def _audio_transcriber_input_path(source_path: str, *, scratch_parent: Path) -> tuple[str, tempfile.TemporaryDirectory[str] | None]:
    suffix = Path(source_path).suffix.lower()
    if suffix == ".wav":
        return source_path, None
    ffmpeg = _which_local_tool("ffmpeg")
    if not ffmpeg:
        return source_path, None
    scratch_parent.mkdir(parents=True, exist_ok=True)
    temp_dir = tempfile.TemporaryDirectory(prefix="audio-", dir=scratch_parent)
    wav_path = Path(temp_dir.name) / "input.wav"
    convert = subprocess.run(
        [ffmpeg, "-y", "-i", source_path, "-ar", "16000", "-ac", "1", "-c:a", "pcm_s16le", str(wav_path)],
        capture_output=True,
        text=True,
        check=False,
        timeout=_MEDIA_COMMAND_TIMEOUT_SECONDS,
    )
    if convert.returncode != 0:
        temp_dir.cleanup()
        failure_output = (convert.stderr or convert.stdout).strip() or "ffmpeg audio conversion failed"
        raise RuntimeError(failure_output)
    return str(wav_path), temp_dir


def audio_transcription_ready() -> bool:
    """Whether _local_audio_transcribe has something to work with, in the order in which it chooses."""
    if os.environ.get("NULLION_AUDIO_TRANSCRIBE_COMMAND", "").strip():
        return True
    selection = _media_model_selection(
        "NULLION_AUDIO_TRANSCRIBE_PROVIDER", "NULLION_AUDIO_TRANSCRIBE_MODEL", "NULLION_AUDIO_TRANSCRIBE_ENABLED")
    if selection is None:
        return bool(_which_local_tool("whisper-cli"))
    provider = selection[0].lower()
    return (provider in {"openai", "groq", "custom"} and bool(_provider_key_for_media(provider))
            and (provider != "custom" or bool(os.environ.get("NULLION_MEDIA_CUSTOM_BASE_URL", "").strip())))


def _local_audio_transcribe(path: str, language: str | None) -> dict[str, object]:
    template = os.environ.get("NULLION_AUDIO_TRANSCRIBE_COMMAND", "").strip()
    source_path = str(Path(path).expanduser())
    if template:
        prepared_path, temp_dir = _audio_transcriber_input_path(source_path, scratch_parent=messaging_media_scratch_root())
        try:
            completed = _run_media_command_template(
                template,
                substitutions={
                    "input": prepared_path,
                    "path": prepared_path,
                    "language": language or "",
                },
            )
            text = completed.stdout.strip()
            if not text:
                raise RuntimeError("audio transcription provider returned no text")
            return {
                "text": text,
                "language": language,
                "provider": "local_media_provider",
            }
        finally:
            if temp_dir is not None:
                temp_dir.cleanup()
    model_selection = _media_model_selection(
        "NULLION_AUDIO_TRANSCRIBE_PROVIDER",
        "NULLION_AUDIO_TRANSCRIBE_MODEL",
        "NULLION_AUDIO_TRANSCRIBE_ENABLED",
    )
    if model_selection is not None:
        provider, model = model_selection
        return _model_audio_transcribe(provider, model, path, language)
    return _default_local_audio_transcribe(source_path, language)


def _model_audio_transcribe(provider: str, model: str, path: str, language: str | None) -> dict[str, object]:
    provider_l = provider.strip().lower()
    if provider_l == "codex":
        raise RuntimeError(
            "Codex OAuth cannot be used for audio transcription. "
            "Configure a platform API key or an OpenAI-compatible transcription endpoint."
        )
    try:
        from openai import OpenAI
    except Exception as exc:  # pragma: no cover - optional dependency guard
        raise RuntimeError("openai package is required for provider-backed audio transcription") from exc
    api_key = _provider_key_for_media(provider)
    if not api_key:
        raise RuntimeError(f"{provider} audio transcription requires an API key")
    provider_base_urls = {
        "groq": "https://api.groq.com/openai/v1",
        "custom": os.environ.get("NULLION_MEDIA_CUSTOM_BASE_URL", "").strip(),
    }
    base_url = provider_base_urls.get(provider_l)
    if provider_l not in {"openai", "groq", "custom"}:
        raise RuntimeError(f"audio transcription model provider is not supported: {provider}")
    if provider_l == "custom" and not base_url:
        raise RuntimeError("custom audio transcription requires NULLION_MEDIA_CUSTOM_BASE_URL")
    client = OpenAI(api_key=api_key, base_url=base_url or None)
    kwargs: dict[str, object] = {"model": model}
    if language and "gpt-transcribe" in model.lower():
        kwargs["extra_body"] = {"languages": [language]}
    elif language:
        kwargs["language"] = language
    with Path(path).expanduser().open("rb") as handle:
        result = client.audio.transcriptions.create(file=handle, **kwargs)
    text = getattr(result, "text", None)
    if not isinstance(text, str) or not text.strip():
        if isinstance(result, dict):
            text = str(result.get("text") or "")
    if not str(text or "").strip():
        raise RuntimeError("audio transcription provider returned no text")
    return {
        "text": str(text).strip(),
        "language": language,
        "provider": f"{provider}:{model}",
    }


def _default_local_audio_transcribe(path: str, language: str | None) -> dict[str, object]:
    whisper_cli = _which_local_tool("whisper-cli")
    if whisper_cli:
        scratch_root = messaging_media_scratch_root()
        whisper_input, temp_dir = _audio_transcriber_input_path(path, scratch_parent=scratch_root)
        try:
            argv = [whisper_cli]
            model_path = _whisper_cpp_model_path()
            if model_path.exists():
                argv.extend(["-m", str(model_path)])
            argv.extend(["-f", whisper_input, "-nt"])
            if language:
                argv.extend(["-l", language])
            completed = subprocess.run(
                argv,
                capture_output=True,
                text=True,
                check=False,
                timeout=_MEDIA_COMMAND_TIMEOUT_SECONDS,
            )
            if completed.returncode != 0:
                failure_output = (completed.stderr or completed.stdout).strip() or "whisper-cli failed"
                raise RuntimeError(failure_output)
            text = completed.stdout.strip()
            if not text:
                raise RuntimeError("whisper-cli returned no text")
            return {
                "text": text,
                "language": language,
                "provider": "local_media_provider:whisper-cli",
            }
        finally:
            if temp_dir is not None:
                temp_dir.cleanup()

    raise RuntimeError(
        "No local audio transcriber found. Set NULLION_AUDIO_TRANSCRIBE_COMMAND, "
        "or install whisper.cpp and configure whisper-cli with a small GGML model."
    )


def _local_image_extract_text(path: str) -> dict[str, object]:
    template = os.environ.get("NULLION_IMAGE_OCR_COMMAND", "").strip()
    if template:
        source_path = str(Path(path).expanduser())
        completed = _run_media_command_template(
            template,
            substitutions={
                "input": source_path,
                "path": source_path,
            },
        )
        text = completed.stdout.strip()
        if not text:
            raise RuntimeError("image OCR provider returned no text")
        return {
            "text": text,
            "provider": "local_media_provider",
        }
    model_selection = _media_model_selection(
        "NULLION_IMAGE_OCR_PROVIDER",
        "NULLION_IMAGE_OCR_MODEL",
        "NULLION_IMAGE_OCR_ENABLED",
    )
    if model_selection is not None:
        provider, model = model_selection
        return _model_image_extract_text(provider, model, path)
    if shutil.which("tesseract") is not None:
        template = "tesseract {input} stdout"
    else:
        raise RuntimeError(
            "local_media_provider requires NULLION_IMAGE_OCR_COMMAND or tesseract for image_extract_text"
        )
    source_path = str(Path(path).expanduser())
    completed = _run_media_command_template(
        template,
        substitutions={
            "input": source_path,
            "path": source_path,
        },
    )
    text = completed.stdout.strip()
    if not text:
        raise RuntimeError("image OCR provider returned no text")
    return {
        "text": text,
        "provider": "local_media_provider",
    }


def _model_image_extract_text(provider: str, model: str, path: str) -> dict[str, object]:
    from nullion.model_clients import build_model_client_from_settings

    source = Path(path).expanduser()
    media_type = mimetypes.guess_type(str(source))[0] or "image/png"
    encoded = base64.b64encode(source.read_bytes()).decode("ascii")
    settings = _media_settings_for_model(provider, model)
    client = build_model_client_from_settings(settings)
    create_kwargs = {
        "messages": [
            {
                "role": "user",
                "content": [
                    {
                        "type": "text",
                        "text": "Extract all visible text from this image. Return only the extracted text.",
                    },
                    {
                        "type": "image",
                        "source": {
                            "type": "base64",
                            "media_type": media_type,
                            "data": encoded,
                        },
                    },
                ],
            }
        ],
        "tools": [],
    }
    if "max_tokens" in inspect.signature(client.create).parameters:
        create_kwargs["max_tokens"] = 2048
    result = client.create(**create_kwargs)
    content = result.get("content") if isinstance(result, dict) else None
    parts: list[str] = []
    if isinstance(content, list):
        for block in content:
            if isinstance(block, dict) and block.get("type") == "text" and isinstance(block.get("text"), str):
                parts.append(str(block["text"]))
    text = "\n".join(part.strip() for part in parts if part.strip()).strip()
    if not text:
        raise RuntimeError("image OCR provider returned no text")
    return {
        "text": text,
        "provider": f"{provider}:{model}",
    }


def _local_image_generate(prompt: str, output_path: str, size: str | None, source_path: str | None = None) -> dict[str, object]:
    if _media_capability_disabled("NULLION_IMAGE_GENERATE_ENABLED"):
        raise RuntimeError("image_generate provider is not configured")
    template = os.environ.get("NULLION_IMAGE_GENERATE_COMMAND", "").strip()
    if template:
        return _command_image_generate(template, prompt, output_path, size, source_path=source_path)
    model_selection = _media_model_selection(
        "NULLION_IMAGE_GENERATE_PROVIDER",
        "NULLION_IMAGE_GENERATE_MODEL",
        "NULLION_IMAGE_GENERATE_ENABLED",
    )
    if model_selection is not None:
        provider, model = model_selection
        return _model_image_generate(provider, model, prompt, output_path, size, source_path=source_path)
    return _fallback_svg_image_generate(prompt, output_path, size)


def _fallback_svg_image_generate(
    prompt: str,
    output_path: str,
    size: str | None,
    *,
    fallback_error: str | None = None,
) -> dict[str, object]:
    requested = Path(output_path).expanduser()
    resolved_output = requested if requested.suffix.lower() == ".svg" else requested.with_suffix(".svg")
    resolved_output.parent.mkdir(parents=True, exist_ok=True)
    cleaned_prompt = " ".join(str(prompt or "").split()).strip() or "Generated image"
    title = cleaned_prompt[:90]
    subtitle = "Local SVG fallback - configure an image model for raster generation"
    safe_title = html.escape(title)
    safe_subtitle = html.escape(subtitle)
    safe_prompt = html.escape(cleaned_prompt[:260])
    svg = f"""<svg xmlns="http://www.w3.org/2000/svg" width="1024" height="1024" viewBox="0 0 1024 1024" role="img" aria-label="{safe_title}">
  <defs>
    <linearGradient id="bg" x1="0" x2="1" y1="0" y2="1">
      <stop offset="0" stop-color="#12212f"/>
      <stop offset="0.52" stop-color="#145244"/>
      <stop offset="1" stop-color="#15233f"/>
    </linearGradient>
    <radialGradient id="glow" cx="50%" cy="42%" r="55%">
      <stop offset="0" stop-color="#8be9d4" stop-opacity="0.55"/>
      <stop offset="1" stop-color="#8be9d4" stop-opacity="0"/>
    </radialGradient>
  </defs>
  <rect width="1024" height="1024" rx="64" fill="url(#bg)"/>
  <circle cx="512" cy="410" r="360" fill="url(#glow)"/>
  <g fill="none" stroke-linecap="round">
    <path d="M220 680 C350 510 674 510 804 680" stroke="#f6d56f" stroke-width="28" opacity="0.9"/>
    <path d="M300 590 C400 410 624 410 724 590" stroke="#5be7c4" stroke-width="22" opacity="0.9"/>
    <path d="M380 530 C450 360 574 360 644 530" stroke="#61a8ff" stroke-width="18" opacity="0.9"/>
  </g>
  <circle cx="512" cy="505" r="96" fill="#0c1723" opacity="0.82"/>
  <circle cx="480" cy="482" r="11" fill="#f7fbff"/>
  <circle cx="545" cy="482" r="11" fill="#f7fbff"/>
  <path d="M470 542 C500 568 532 568 560 542" fill="none" stroke="#f7fbff" stroke-width="10" stroke-linecap="round"/>
  <text x="512" y="120" text-anchor="middle" font-family="Inter, Arial, sans-serif" font-size="44" font-weight="800" fill="#f7fbff">{safe_title}</text>
  <text x="512" y="880" text-anchor="middle" font-family="Inter, Arial, sans-serif" font-size="24" fill="#d6fff4">{safe_subtitle}</text>
  <foreignObject x="172" y="742" width="680" height="104">
    <div xmlns="http://www.w3.org/1999/xhtml" style="font-family: Inter, Arial, sans-serif; color: #effffb; font-size: 24px; line-height: 1.35; text-align: center;">{safe_prompt}</div>
  </foreignObject>
</svg>
"""
    resolved_output.write_text(svg, encoding="utf-8")
    raster_path = _write_fallback_raster_image(
        requested,
        cleaned_prompt=cleaned_prompt,
        title=title,
        subtitle=subtitle,
        size=size,
    )
    return {
        "path": str(resolved_output),
        "provider": "local_svg_fallback",
        "size": size,
        "fallback_used": True,
        "setup": "Configure an LLM/image provider that supports image generation for raster output.",
        **({"raster_path": str(raster_path)} if raster_path is not None else {}),
        **({"fallback_error": fallback_error} if fallback_error else {}),
    }


def _fallback_raster_size(size: str | None) -> tuple[int, int]:
    if isinstance(size, str):
        match = re.match(r"^\s*(\d{2,4})\s*x\s*(\d{2,4})\s*$", size)
        if match:
            width = max(256, min(2048, int(match.group(1))))
            height = max(256, min(2048, int(match.group(2))))
            return width, height
    return 1024, 1024


def _write_fallback_raster_image(
    requested: Path,
    *,
    cleaned_prompt: str,
    title: str,
    subtitle: str,
    size: str | None,
) -> Path | None:
    if requested.suffix.lower() not in {".png", ".jpg", ".jpeg"}:
        return None
    try:
        from PIL import Image, ImageDraw, ImageFont
    except Exception:
        return None
    try:
        width, height = _fallback_raster_size(size)
        image = Image.new("RGB", (width, height), "#12212f")
        draw = ImageDraw.Draw(image)
        for y in range(height):
            blend = y / max(1, height - 1)
            r = int(18 * (1 - blend) + 21 * blend)
            g = int(33 * (1 - blend) + 82 * blend)
            b = int(47 * (1 - blend) + 68 * blend)
            draw.line((0, y, width, y), fill=(r, g, b))
        for radius, color in (
            (int(width * 0.36), "#2b806e"),
            (int(width * 0.24), "#314d82"),
        ):
            x0 = width // 2 - radius
            y0 = int(height * 0.42) - radius
            draw.ellipse((x0, y0, x0 + radius * 2, y0 + radius * 2), outline=color, width=max(4, width // 80))
        title_font = ImageFont.load_default(size=max(20, width // 22))
        body_font = ImageFont.load_default(size=max(14, width // 42))
        small_font = ImageFont.load_default(size=max(12, width // 54))
        title_lines = textwrap.wrap(title, width=28)[:3]
        y = int(height * 0.10)
        for line in title_lines:
            bbox = draw.textbbox((0, 0), line, font=title_font)
            draw.text(((width - (bbox[2] - bbox[0])) // 2, y), line, fill="#f7fbff", font=title_font)
            y += bbox[3] - bbox[1] + max(8, height // 80)
        prompt_lines = textwrap.wrap(cleaned_prompt[:260], width=45)[:5]
        y = int(height * 0.70)
        for line in prompt_lines:
            bbox = draw.textbbox((0, 0), line, font=body_font)
            draw.text(((width - (bbox[2] - bbox[0])) // 2, y), line, fill="#effffb", font=body_font)
            y += bbox[3] - bbox[1] + max(5, height // 120)
        bbox = draw.textbbox((0, 0), subtitle, font=small_font)
        draw.text(((width - (bbox[2] - bbox[0])) // 2, int(height * 0.90)), subtitle, fill="#d6fff4", font=small_font)
        requested.parent.mkdir(parents=True, exist_ok=True)
        if requested.suffix.lower() in {".jpg", ".jpeg"}:
            image.save(requested, quality=92)
        else:
            image.save(requested)
        return requested
    except Exception:
        return None


def _command_image_generate(
    template: str,
    prompt: str,
    output_path: str,
    size: str | None,
    *,
    source_path: str | None = None,
) -> dict[str, object]:
    resolved_output = str(Path(output_path).expanduser())
    scratch_root = messaging_media_scratch_root()
    scratch_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="image-", dir=scratch_root) as temp_dir:
        prompt_file = Path(temp_dir) / "prompt.txt"
        prompt_file.write_text(prompt, encoding="utf-8")
        _run_media_command_template(
            template,
            substitutions={
                "prompt": prompt,
                "prompt_file": str(prompt_file),
                "output": resolved_output,
                "output_path": resolved_output,
                "size": size or "",
                "input": str(Path(source_path).expanduser()) if source_path else "",
                "source": str(Path(source_path).expanduser()) if source_path else "",
                "source_path": str(Path(source_path).expanduser()) if source_path else "",
            },
            timeout_seconds=max(_MEDIA_COMMAND_TIMEOUT_SECONDS, 180),
        )
    if not Path(resolved_output).expanduser().exists():
        raise RuntimeError("image generation provider did not create the requested output file")
    return {
        "path": resolved_output,
        "provider": "local_media_provider",
        "size": size,
    }


def _write_image_url_to_path(image_url: str, output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    if image_url.startswith("data:"):
        _, _, encoded = image_url.partition(",")
        if not encoded:
            raise RuntimeError("image generation provider returned an empty image data URL")
        output.write_bytes(base64.b64decode(encoded))
        return
    with urllib.request.urlopen(image_url, timeout=_MEDIA_COMMAND_TIMEOUT_SECONDS) as response_body:
        output.write_bytes(response_body.read())


def _openrouter_image_config(size: str | None) -> dict[str, str]:
    normalized = str(size or "").strip().lower()
    if normalized in {"1024x1024", "1k"}:
        return {"image_size": "1K", "aspect_ratio": "1:1"}
    if normalized in {"512x512", "0.5k"}:
        return {"image_size": "0.5K", "aspect_ratio": "1:1"}
    if normalized in {"2048x2048", "2k"}:
        return {"image_size": "2K", "aspect_ratio": "1:1"}
    if normalized in {"4096x4096", "4k"}:
        return {"image_size": "4K", "aspect_ratio": "1:1"}
    if "x" in normalized:
        width_raw, _, height_raw = normalized.partition("x")
        try:
            width = int(width_raw)
            height = int(height_raw)
        except ValueError:
            return {}
        if width > 0 and height > 0:
            from math import gcd

            divisor = gcd(width, height)
            return {"aspect_ratio": f"{width // divisor}:{height // divisor}"}
    return {}


def _openrouter_image_generate(
    api_key: str,
    model: str,
    prompt: str,
    output_path: str,
    size: str | None,
    *,
    source_path: str | None = None,
) -> dict[str, object]:
    # The Images API serves every OpenRouter image model. Chat Completions
    # refuses the ones that only produce images.
    payload: dict[str, object] = {"model": model, "prompt": prompt}
    if source_path:
        source = Path(source_path).expanduser()
        media_type = mimetypes.guess_type(str(source))[0] or "image/png"
        encoded = base64.b64encode(source.read_bytes()).decode("ascii")
        payload["input_references"] = [
            {"type": "image_url", "image_url": {"url": f"data:{media_type};base64,{encoded}"}},
        ]
    image_config = _openrouter_image_config(size)
    if "aspect_ratio" in image_config:
        payload["aspect_ratio"] = image_config["aspect_ratio"]
    # 1K is the default, and some models accept no resolution at all.
    resolution = {"0.5K": "512"}.get(image_config.get("image_size", ""), image_config.get("image_size"))
    if resolution and resolution != "1K":
        payload["resolution"] = resolution
    request = urllib.request.Request(
        "https://openrouter.ai/api/v1/images",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=_MEDIA_COMMAND_TIMEOUT_SECONDS) as response_body:
            response_payload = json.loads(response_body.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.reason
        try:
            error_payload = json.loads(exc.read().decode("utf-8"))
            if isinstance(error_payload, dict):
                error = error_payload.get("error")
                if isinstance(error, dict) and error.get("message"):
                    detail = str(error["message"])
        except Exception:
            pass
        finally:
            close_http_error_response(exc)
        raise RuntimeError(f"OpenRouter image generation failed ({exc.code}): {detail}") from exc

    data = response_payload.get("data") if isinstance(response_payload, dict) else None
    first = data[0] if isinstance(data, list) and data else None
    image_url = None
    if isinstance(first, dict):
        encoded_image = first.get("b64_json")
        image_url = f"data:image/png;base64,{encoded_image}" if encoded_image else first.get("url")
    if not isinstance(image_url, str) or not image_url:
        raise RuntimeError(
            "OpenRouter image generation returned no image. Confirm the configured model supports image output."
        )
    output = Path(output_path).expanduser()
    _write_image_url_to_path(image_url, output)
    return {
        "path": str(output),
        "provider": f"openrouter:{model}",
        "size": size,
    }


def _request_gemini_json(url: str, *, api_key: str, payload: dict[str, object]) -> dict[str, object]:
    request = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "x-goog-api-key": api_key,
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=_MEDIA_COMMAND_TIMEOUT_SECONDS) as response_body:
            decoded = json.loads(response_body.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.reason
        try:
            error_payload = json.loads(exc.read().decode("utf-8"))
            if isinstance(error_payload, dict):
                error = error_payload.get("error")
                if isinstance(error, dict) and error.get("message"):
                    detail = str(error["message"])
        except Exception:
            pass
        finally:
            close_http_error_response(exc)
        raise RuntimeError(f"Gemini image generation failed ({exc.code}): {detail}") from exc
    if not isinstance(decoded, dict):
        raise RuntimeError("Gemini image generation returned a non-object response")
    return decoded


def _gemini_model_name(model: str) -> str:
    return model.strip().removeprefix("models/")


def _gemini_imagen_generate(
    api_key: str,
    model: str,
    prompt: str,
    output_path: str,
    size: str | None,
    *,
    source_path: str | None = None,
) -> dict[str, object]:
    if source_path:
        raise RuntimeError(
            "The configured Gemini Imagen model supports text-to-image only. "
            "Use a Gemini image model such as gemini-3.1-flash-image for image edits."
        )
    image_config = _openrouter_image_config(size)
    parameters: dict[str, object] = {"sampleCount": 1}
    if image_config.get("image_size") in {"1K", "2K"}:
        parameters["imageSize"] = image_config["image_size"]
    if image_config.get("aspect_ratio") in {"1:1", "3:4", "4:3", "9:16", "16:9"}:
        parameters["aspectRatio"] = image_config["aspect_ratio"]
    response_payload = _request_gemini_json(
        f"https://generativelanguage.googleapis.com/v1beta/models/{_gemini_model_name(model)}:predict",
        api_key=api_key,
        payload={
            "instances": [{"prompt": prompt}],
            "parameters": parameters,
        },
    )
    predictions = response_payload.get("predictions")
    first = predictions[0] if isinstance(predictions, list) and predictions else None
    encoded = None
    if isinstance(first, dict):
        encoded = first.get("bytesBase64Encoded") or first.get("bytes_base64_encoded")
    if not isinstance(encoded, str) or not encoded:
        raise RuntimeError("Gemini Imagen returned no image.")
    output = Path(output_path).expanduser()
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_bytes(base64.b64decode(encoded))
    return {
        "path": str(output),
        "provider": f"gemini:{model}",
        "size": size,
    }


def _gemini_native_image_generate(
    api_key: str,
    model: str,
    prompt: str,
    output_path: str,
    size: str | None,
    *,
    source_path: str | None = None,
) -> dict[str, object]:
    parts: list[dict[str, object]] = [{"text": prompt}]
    if source_path:
        source = Path(source_path).expanduser()
        media_type = mimetypes.guess_type(str(source))[0] or "image/png"
        parts.append(
            {
                "inline_data": {
                    "mime_type": media_type,
                    "data": base64.b64encode(source.read_bytes()).decode("ascii"),
                }
            }
        )
    image_config = _openrouter_image_config(size)
    generation_config: dict[str, object] = {"responseModalities": ["TEXT", "IMAGE"]}
    if image_config:
        generation_config["imageConfig"] = {
            **({"imageSize": image_config["image_size"]} if "image_size" in image_config else {}),
            **({"aspectRatio": image_config["aspect_ratio"]} if "aspect_ratio" in image_config else {}),
        }
    response_payload = _request_gemini_json(
        f"https://generativelanguage.googleapis.com/v1beta/models/{_gemini_model_name(model)}:generateContent",
        api_key=api_key,
        payload={
            "contents": [{"role": "user", "parts": parts}],
            "generationConfig": generation_config,
        },
    )
    candidates = response_payload.get("candidates")
    first_candidate = candidates[0] if isinstance(candidates, list) and candidates else None
    content = first_candidate.get("content") if isinstance(first_candidate, dict) else None
    response_parts = content.get("parts") if isinstance(content, dict) else None
    encoded = None
    if isinstance(response_parts, list):
        for part in response_parts:
            if not isinstance(part, dict):
                continue
            inline_data = part.get("inlineData") or part.get("inline_data")
            if isinstance(inline_data, dict) and isinstance(inline_data.get("data"), str):
                encoded = inline_data["data"]
                break
    if not encoded:
        raise RuntimeError(
            "Gemini image generation returned no image. Confirm the configured model supports image output."
        )
    output = Path(output_path).expanduser()
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_bytes(base64.b64decode(encoded))
    return {
        "path": str(output),
        "provider": f"gemini:{model}",
        "size": size,
    }


def _gemini_image_generate(
    api_key: str,
    model: str,
    prompt: str,
    output_path: str,
    size: str | None,
    *,
    source_path: str | None = None,
) -> dict[str, object]:
    model_l = _gemini_model_name(model).lower()
    if model_l.startswith("imagen-"):
        return _gemini_imagen_generate(
            api_key,
            model,
            prompt,
            output_path,
            size,
            source_path=source_path,
        )
    return _gemini_native_image_generate(
        api_key,
        model,
        prompt,
        output_path,
        size,
        source_path=source_path,
    )


def _xai_image_response(client, model: str, prompt: str, size: str | None, source: Path | None):
    """xAI sizes images by ratio and tier, and takes edits as JSON."""
    from openai.types import ImagesResponse

    config = _openrouter_image_config(size)
    body: dict[str, object] = {"model": model, "prompt": prompt, "response_format": "b64_json"}
    if config.get("aspect_ratio") in {
        "1:1", "3:4", "4:3", "9:16", "16:9", "2:3", "3:2", "1:2", "2:1", "21:9", "5:2",
    }:
        body["aspect_ratio"] = config["aspect_ratio"]
    if config.get("image_size") in {"2K", "4K"}:
        body["resolution"] = "2k"
    if source is None:
        return client.post("/images/generations", body=body, cast_to=ImagesResponse)
    media_type = mimetypes.guess_type(str(source))[0] or "image/png"
    encoded = base64.b64encode(source.read_bytes()).decode("ascii")
    body["image"] = {"type": "image_url", "url": f"data:{media_type};base64,{encoded}"}
    return client.post("/images/edits", body=body, cast_to=ImagesResponse)


def _codex_image_size(size: str | None) -> str | None:
    """The closest of the three shapes the image tool documents. Without a wish it chooses."""
    width, _, height = str(size or "").lower().partition("x")
    if not (width.strip().isdecimal() and height.strip().isdecimal() and int(width) and int(height)):
        return None
    ratio = int(width) / int(height)
    return "1536x1024" if ratio > 1.2 else "1024x1536" if ratio < 1 / 1.2 else "1024x1024"


def _codex_image_generate(model: str, prompt: str, output_path: str, size: str | None,
                          *, source_path: str | None = None) -> dict[str, object]:
    """The chosen chat model makes the picture with the image tool of the ChatGPT plan."""
    from nullion.config import load_settings, provider_environment
    from nullion.credential_store import load_encrypted_credentials
    from nullion.model_clients import build_model_client_from_settings

    stored = load_encrypted_credentials() or {}
    client = build_model_client_from_settings(load_settings(
        env=provider_environment("codex", model, stored=stored)))
    content: list[dict[str, object]] = [{"type": "text", "text": prompt}]
    if source_path:
        source = Path(source_path).expanduser()
        content.append({"type": "image", "source": {
            "type": "base64", "media_type": mimetypes.guess_type(str(source))[0] or "image/png",
            "data": base64.b64encode(source.read_bytes()).decode("ascii")}})
    output = Path(output_path).expanduser()
    size = _codex_image_size(size)
    try:
        result = client.create_image(
            messages=[{"role": "user", "content": content}], size=size,
            output_format={".jpg": "jpeg", ".jpeg": "jpeg", ".webp": "webp"}.get(output.suffix.lower(), "png"))
    finally:
        client.close()
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_bytes(result["image"])
    return {"path": str(output), "provider": f"codex:{model}", "size": size}


def _model_image_generate(
    provider: str,
    model: str,
    prompt: str,
    output_path: str,
    size: str | None,
    *,
    source_path: str | None = None,
) -> dict[str, object]:
    provider_l = provider.strip().lower()
    if provider_l == "codex":
        # The ChatGPT sign-in, and nothing else: a refusal never turns into a paid request with an API key.
        return _codex_image_generate(model, prompt, output_path, size, source_path=source_path)
    api_key = _provider_key_for_media(provider)
    if not api_key:
        raise RuntimeError(f"{provider} image generation requires an API key")
    if provider_l in {"openrouter", "openrouter-key"}:
        return _openrouter_image_generate(
            api_key,
            model,
            prompt,
            output_path,
            size,
            source_path=source_path,
        )
    if provider_l == "gemini":
        return _gemini_image_generate(
            api_key,
            model,
            prompt,
            output_path,
            size,
            source_path=source_path,
        )
    try:
        from openai import OpenAI
    except Exception as exc:  # pragma: no cover - optional dependency guard
        raise RuntimeError("openai package is required for provider-backed image generation") from exc
    provider_base_urls = {
        "gemini": "https://generativelanguage.googleapis.com/v1beta/openai/",
        "groq": "https://api.groq.com/openai/v1",
        "mistral": "https://api.mistral.ai/v1",
        "deepseek": "https://api.deepseek.com/v1",
        "xai": "https://api.x.ai/v1",
        "together": "https://api.together.xyz/v1",
    }
    base_url = provider_base_urls.get(provider_l)
    if provider_l == "custom":
        base_url = os.environ.get("NULLION_MEDIA_CUSTOM_BASE_URL", "").strip()
        if not base_url:
            raise RuntimeError("custom image generation requires NULLION_MEDIA_CUSTOM_BASE_URL")
    client = OpenAI(api_key=api_key, base_url=base_url or None)
    source_image = Path(source_path).expanduser() if source_path else None
    if provider_l == "xai":
        response = _xai_image_response(client, model, prompt, size, source_image)
    elif source_image is not None:
        with source_image.open("rb") as image_file:
            response = client.images.edit(
                model=model,
                image=image_file,
                prompt=prompt,
                size=size or "1024x1024",
            )
    else:
        response = client.images.generate(
            model=model,
            prompt=prompt,
            size=size or "1024x1024",
        )
    data = getattr(response, "data", None)
    first = data[0] if isinstance(data, list) and data else None
    b64_json = getattr(first, "b64_json", None) if first is not None else None
    url = getattr(first, "url", None) if first is not None else None
    output = Path(output_path).expanduser()
    if isinstance(b64_json, str) and b64_json:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_bytes(base64.b64decode(b64_json))
    elif isinstance(url, str) and url:
        _write_image_url_to_path(url, output)
    else:
        raise RuntimeError("image generation provider returned no image")
    return {
        "path": str(output),
        "provider": f"{provider}:{model}",
        "size": size,
    }



def _google_workspace_himalaya_account_args(principal_id: str | None) -> list[str]:
    from nullion.connections import require_workspace_connection_for_principal

    connection = require_workspace_connection_for_principal(principal_id, "google_workspace_provider")
    if connection is None or not connection.provider_profile:
        return []
    return ["--account", connection.provider_profile]


def _himalaya_pattern(text: str) -> str:
    """Quote one search value, so its words cannot be read as query operators."""
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'


def _himalaya_message_detail(message_id: str, text: str) -> dict[str, object]:
    """Himalaya prints a message as its readable headers, a blank line and the body."""
    headers, _, body = text.replace("\r\n", "\n").partition("\n\n")
    message = email.message_from_string(headers + "\n\n", policy=policy.default)
    return {
        **_message_to_summary(message_id, message),
        "cc": _message_addresses(message, "Cc"),
        "body": body.strip(),
    }


def _google_workspace_email_search(
    query: str,
    limit: int,
    *,
    principal_id: str | None = None,
) -> list[dict[str, object]]:
    if shutil.which("himalaya") is None:
        raise RuntimeError("google_workspace_provider requires himalaya to be installed")
    pattern = _himalaya_pattern(query)
    completed = subprocess.run(
        [
            "himalaya",
            "envelope",
            "list",
            "--output",
            "json",
            *_google_workspace_himalaya_account_args(principal_id),
            "--page-size",
            str(limit),
            "subject",
            pattern,
            "or",
            "from",
            pattern,
            "or",
            "body",
            pattern,
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=20,
    )
    if completed.returncode != 0:
        failure_output = (completed.stderr or completed.stdout).strip() or "email search failed"
        raise RuntimeError(failure_output)
    stdout = completed.stdout.strip()
    if not stdout:
        return []
    payload = json.loads(stdout)
    if not isinstance(payload, list):
        raise RuntimeError("google_workspace_provider returned non-list envelope payload")
    return payload



def _google_workspace_email_read(
    message_id: str,
    *,
    principal_id: str | None = None,
) -> dict[str, object]:
    if shutil.which("himalaya") is None:
        raise RuntimeError("google_workspace_provider requires himalaya to be installed")
    completed = subprocess.run(
        [
            "himalaya",
            "message",
            "read",
            "--output",
            "json",
            *_google_workspace_himalaya_account_args(principal_id),
            "--preview",
            *(part for name in ("From", "To", "Cc", "Subject", "Date") for part in ("--header", name)),
            message_id,
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=20,
    )
    if completed.returncode != 0:
        failure_output = (completed.stderr or completed.stdout).strip() or "email read failed"
        raise RuntimeError(failure_output)
    stdout = completed.stdout.strip()
    if not stdout:
        raise RuntimeError("google_workspace_provider returned empty email payload")
    payload = json.loads(stdout)
    if isinstance(payload, str):
        return _himalaya_message_detail(message_id, payload)
    if not isinstance(payload, dict):
        raise RuntimeError("google_workspace_provider returned non-object email payload")
    return payload



def _google_workspace_calendar_list(start: str, end: str, max_results: int) -> list[dict[str, object]]:
    if not _GOOGLE_WORKSPACE_SCRIPT.exists():
        raise RuntimeError("google_workspace_provider requires local google_api.py wrapper")
    completed = subprocess.run(
        [
            sys.executable,
            str(_GOOGLE_WORKSPACE_SCRIPT),
            "calendar",
            "list",
            "--start",
            start,
            "--end",
            end,
            "--max",
            str(max_results),
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=20,
    )
    if completed.returncode != 0:
        failure_output = (completed.stderr or completed.stdout).strip() or "calendar list failed"
        raise RuntimeError(failure_output)
    stdout = completed.stdout.strip()
    if not stdout:
        return []
    payload = json.loads(stdout)
    if not isinstance(payload, list):
        raise RuntimeError("google_workspace_provider returned non-list calendar payload")
    return payload


def _custom_api_connection(principal_id: str | None):
    from nullion.connections import require_workspace_connection_for_principal

    return require_workspace_connection_for_principal(principal_id, "custom_api_provider")


def _custom_api_base_url(connection: object | None) -> str:
    from nullion.connections import normalize_connection_text

    profile = getattr(connection, "provider_profile", None)
    normalized = normalize_connection_text(profile)
    if normalized.startswith(("http://", "https://")):
        return normalized.rstrip("/")
    return _require_env("NULLION_CUSTOM_API_BASE_URL", provider_name="custom_api_provider").rstrip("/")


def _custom_api_token(connection: object | None) -> str:
    from nullion.connections import normalize_connection_text

    credential_ref = getattr(connection, "credential_ref", None) or getattr(connection, "provider_profile", None)
    candidates: list[str] = []
    ref = normalize_connection_text(credential_ref)
    if ref:
        candidates.append(ref.removeprefix("env:"))
    candidates.append("NULLION_CUSTOM_API_TOKEN")
    for name in candidates:
        value = os.environ.get(name, "").strip()
        if value:
            return value
    labels = " or ".join(dict.fromkeys(candidates))
    raise RuntimeError(f"custom_api_provider requires {labels}")


def _custom_api_headers(connection: object | None) -> dict[str, str]:
    return {
        "Accept": "application/json",
        "Authorization": f"Bearer {_custom_api_token(connection)}",
    }


def _custom_api_email_search(
    query: str,
    limit: int,
    *,
    principal_id: str | None = None,
) -> list[dict[str, object]]:
    connection = _custom_api_connection(principal_id)
    base_url = _custom_api_base_url(connection)
    payload = _request_json(
        f"{base_url}/email/search?{urlencode({'q': query, 'limit': str(_clamped_limit(limit))})}",
        headers=_custom_api_headers(connection),
    )
    from nullion.provider_payloads import project_custom_email_search

    return project_custom_email_search(payload)


def _custom_api_email_read(
    message_id: str,
    *,
    principal_id: str | None = None,
) -> dict[str, object]:
    connection = _custom_api_connection(principal_id)
    base_url = _custom_api_base_url(connection)
    payload = _request_json(
        f"{base_url}/email/read/{quote(message_id, safe='')}",
        headers=_custom_api_headers(connection),
    )
    message = payload.get("message", payload)
    if not isinstance(message, dict):
        raise RuntimeError("custom_api_provider returned non-object email payload")
    return message


def _imap_smtp_connection(principal_id: str | None):
    from nullion.connections import require_workspace_connection_for_principal

    return require_workspace_connection_for_principal(principal_id, "imap_smtp_provider")


def _imap_env_prefix(connection: object | None) -> str:
    ref = getattr(connection, "credential_ref", None) or getattr(connection, "provider_profile", None)
    return f"NULLION_IMAP_{_env_key_from_reference(ref)}"


def _imap_required_env(prefix: str, name: str) -> str:
    from nullion.connections import normalize_connection_text

    env_name = f"{prefix}_{name}"
    value = normalize_connection_text(os.environ.get(env_name, ""))
    if not value:
        raise RuntimeError(f"imap_smtp_provider requires {env_name}")
    return value


def _imap_optional_env(prefix: str, name: str, default: str = "") -> str:
    from nullion.connections import normalize_connection_text

    return normalize_connection_text(os.environ.get(f"{prefix}_{name}", default))


def _imap_security_mode(prefix: str) -> str:
    raw = _imap_optional_env(prefix, "SECURITY").lower()
    if raw in {"ssl", "ssl_tls", "tls", "implicit_tls"}:
        return "ssl"
    if raw in {"starttls", "start_tls"}:
        return "starttls"
    if raw in {"plain", "none", "off", "false", "0", "no"}:
        return "plain"
    legacy_ssl = os.environ.get(f"{prefix}_SSL")
    if legacy_ssl is not None and legacy_ssl.strip().lower() in {"0", "false", "no", "off"}:
        return "plain"
    return "ssl"


def _imap_timeout_seconds(prefix: str) -> int:
    raw = _imap_optional_env(prefix, "TIMEOUT_SECONDS")
    if not raw:
        return 15
    try:
        value = int(raw)
    except ValueError:
        return 15
    return max(3, min(value, 60))


def _imap4_ssl_client(host: str, port: int, *, timeout: int, context: ssl.SSLContext) -> imaplib.IMAP4:
    try:
        return imaplib.IMAP4_SSL(host, port, ssl_context=context, timeout=timeout)
    except TypeError:
        try:
            return imaplib.IMAP4_SSL(host, port, timeout=timeout)
        except TypeError:
            return imaplib.IMAP4_SSL(host, port)


def _imap4_plain_client(host: str, port: int, *, timeout: int) -> imaplib.IMAP4:
    try:
        return imaplib.IMAP4(host, port, timeout=timeout)
    except TypeError:
        return imaplib.IMAP4(host, port)


def _imap_connect(connection: object | None) -> imaplib.IMAP4:
    prefix = _imap_env_prefix(connection)
    host = _imap_required_env(prefix, "HOST")
    username = _imap_required_env(prefix, "USERNAME")
    password = _imap_required_env(prefix, "PASSWORD")
    from nullion.connections import normalize_connection_text

    raw_port = normalize_connection_text(os.environ.get(f"{prefix}_PORT", ""))
    security = _imap_security_mode(prefix)
    port = int(raw_port) if raw_port else (993 if security == "ssl" else 143)
    timeout = _imap_timeout_seconds(prefix)
    context = ssl.create_default_context()
    if security == "ssl":
        client = _imap4_ssl_client(host, port, timeout=timeout, context=context)
    else:
        client = _imap4_plain_client(host, port, timeout=timeout)
        if security == "starttls":
            try:
                client.starttls(ssl_context=context)
            except TypeError:
                client.starttls()
    client.login(username, password)
    return client


def _imap_select_mailbox(client: imaplib.IMAP4, connection: object | None, *, readonly: bool = True) -> None:
    prefix = _imap_env_prefix(connection)
    from nullion.connections import normalize_connection_text

    mailbox = normalize_connection_text(os.environ.get(f"{prefix}_MAILBOX", "INBOX")) or "INBOX"
    status, _ = client.select(mailbox, readonly=readonly)
    if status != "OK":
        raise RuntimeError(f"imap_smtp_provider could not select mailbox {mailbox}")


def _message_addresses(message: email.message.EmailMessage, header_name: str) -> str:
    value = message.get(header_name, "")
    return str(value or "")


def _message_body(message: email.message.EmailMessage) -> str:
    part = message.get_body(preferencelist=("plain", "html"))
    if part is None:
        return ""
    try:
        return part.get_content().strip()
    except (LookupError, UnicodeError):
        payload = part.get_payload(decode=True) or b""
        return payload.decode("utf-8", errors="replace").strip()


def _message_to_summary(message_id: str, message: email.message.EmailMessage) -> dict[str, object]:
    return {
        "id": message_id,
        "subject": str(message.get("Subject", "")),
        "from": _message_addresses(message, "From"),
        "to": _message_addresses(message, "To"),
        "date": str(message.get("Date", "")),
    }


def _message_to_detail(message_id: str, message: email.message.EmailMessage) -> dict[str, object]:
    attachments: list[dict[str, object]] = []
    if message.is_multipart():
        for part in message.walk():
            filename = part.get_filename()
            if filename:
                attachments.append(
                    {
                        "filename": filename,
                        "content_type": part.get_content_type(),
                    }
                )
    detail = _message_to_summary(message_id, message)
    detail.update(
        {
            "cc": _message_addresses(message, "Cc"),
            "body": _message_body(message),
            "attachments": attachments,
        }
    )
    return detail


def _imap_fetch_message(client: imaplib.IMAP4, message_id: str, fetch_spec: str) -> email.message.EmailMessage:
    status, data = client.uid("FETCH", message_id, fetch_spec)
    if status != "OK":
        raise RuntimeError(f"imap_smtp_provider could not fetch message {message_id}")
    for item in data:
        if isinstance(item, tuple) and isinstance(item[1], (bytes, bytearray)):
            return email.message_from_bytes(bytes(item[1]), policy=policy.default)
    raise RuntimeError(f"imap_smtp_provider returned empty message {message_id}")


def _imap_search_ids(client: imaplib.IMAP4, query: str) -> list[str]:
    # A literal carries spaces, quotes and non-English text without IMAP quoting.
    attempts = [("SEARCH", "CHARSET", "UTF-8", "TEXT")]
    if query.isascii():
        attempts.append(("SEARCH", "TEXT"))
    last_error: Exception | None = None
    for args in attempts:
        client.literal = query.encode("utf-8")
        try:
            status, data = client.uid(*args)
        except imaplib.IMAP4.abort as exc:
            raise RuntimeError(f"imap_smtp_provider email search failed: {exc}") from exc
        except imaplib.IMAP4.error as exc:
            last_error = exc
            continue
        if status == "OK":
            raw_ids = data[0] if data else b""
            if isinstance(raw_ids, bytes):
                return [item.decode("ascii", errors="ignore") for item in raw_ids.split() if item]
            if isinstance(raw_ids, str):
                return [item for item in raw_ids.split() if item]
    if last_error is not None:
        raise RuntimeError(f"imap_smtp_provider email search failed: {last_error}") from last_error
    raise RuntimeError("imap_smtp_provider email search failed")


def _imap_smtp_email_search(
    query: str,
    limit: int,
    *,
    principal_id: str | None = None,
) -> list[dict[str, object]]:
    connection = _imap_smtp_connection(principal_id)
    client = _imap_connect(connection)
    try:
        _imap_select_mailbox(client, connection, readonly=True)
        message_ids = list(reversed(_imap_search_ids(client, query)))[: _clamped_limit(limit)]
        results: list[dict[str, object]] = []
        for message_id in message_ids:
            message = _imap_fetch_message(client, message_id, "(BODY.PEEK[HEADER])")
            results.append(_message_to_summary(message_id, message))
        return results
    finally:
        try:
            client.logout()
        except Exception:
            pass


def _imap_smtp_email_read(
    message_id: str,
    *,
    principal_id: str | None = None,
) -> dict[str, object]:
    connection = _imap_smtp_connection(principal_id)
    client = _imap_connect(connection)
    try:
        _imap_select_mailbox(client, connection, readonly=True)
        message = _imap_fetch_message(client, message_id, "(RFC822)")
        return _message_to_detail(message_id, message)
    finally:
        try:
            client.logout()
        except Exception:
            pass


def _smtp_security_mode(prefix: str) -> str:
    from nullion.connections import normalize_connection_text

    raw = normalize_connection_text(os.environ.get(f"{prefix}_SMTP_SECURITY", "starttls")).lower()
    if raw in {"ssl", "tls", "smtps"}:
        return "ssl"
    if raw in {"plain", "none", "off"}:
        return "plain"
    return "starttls"


def _smtp_default_port(security: str) -> int:
    if security == "ssl":
        return 465
    if security == "starttls":
        return 587
    return 25


def _smtp_optional_env(prefix: str, name: str, fallback: str = "") -> str:
    from nullion.connections import normalize_connection_text

    return normalize_connection_text(os.environ.get(f"{prefix}_{name}", "")) or fallback


def _smtp_recipients(message: email.message.EmailMessage) -> list[str]:
    headers = [value for name in ("To", "Cc", "Bcc") if (value := str(message.get(name, "")).strip())]
    return [address for _display, address in getaddresses(headers) if address]


def _smtp_sender(message: email.message.EmailMessage, username: str) -> str:
    headers = [value for name in ("Sender", "From") if (value := str(message.get(name, "")).strip())]
    for _display, address in getaddresses(headers):
        if address:
            return address
    return username


def _connection_allows_email_write(connection: object | None) -> bool:
    mode = str(getattr(connection, "permission_mode", "read") or "read").strip().lower().replace("-", "_")
    return mode in {"write", "read_write", "readwrite", "rw", "read_and_write"}


def _imap_smtp_email_send(
    message: email.message.EmailMessage,
    attached_paths: list[str] | None = None,
    *,
    principal_id: str | None = None,
) -> dict[str, object]:
    connection = _imap_smtp_connection(principal_id)
    if not _connection_allows_email_write(connection):
        raise RuntimeError(
            "imap_smtp_provider is configured as read-only for email_send. "
            "Change this connection's permission mode to write before sending email."
        )
    prefix = _imap_env_prefix(connection)
    host = _imap_required_env(prefix, "SMTP_HOST")
    security = _smtp_security_mode(prefix)
    raw_port = _smtp_optional_env(prefix, "SMTP_PORT")
    port = int(raw_port) if raw_port else _smtp_default_port(security)
    username = _smtp_optional_env(prefix, "SMTP_USERNAME", _imap_required_env(prefix, "USERNAME"))
    password = _smtp_optional_env(prefix, "SMTP_PASSWORD", _imap_required_env(prefix, "PASSWORD"))
    timeout = _imap_timeout_seconds(prefix)
    context = ssl.create_default_context()
    if security == "ssl":
        client = smtplib.SMTP_SSL(host, port, timeout=timeout, context=context)
    else:
        client = smtplib.SMTP(host, port, timeout=timeout)
        if security == "starttls":
            client.starttls(context=context)
    recipients = _smtp_recipients(message)
    if not recipients:
        raise RuntimeError("imap_smtp_provider email_send requires at least one recipient")
    sender = _smtp_sender(message, username)
    message_for_send = email.message_from_bytes(message.as_bytes(), policy=policy.default)
    if "Bcc" in message_for_send:
        del message_for_send["Bcc"]
    if "From" not in message_for_send and sender:
        message_for_send["From"] = sender
    try:
        if username or password:
            client.login(username, password)
        refused = client.send_message(message_for_send, from_addr=sender or None, to_addrs=recipients)
    finally:
        try:
            client.quit()
        except Exception:
            try:
                client.close()
            except Exception:
                pass
    return {
        "provider_id": "imap_smtp_provider",
        "smtp_host": host,
        "smtp_port": port,
        "smtp_security": security,
        "username": username,
        "from": sender,
        "to": recipients,
        "subject": str(message.get("Subject", "")),
        "attachment_count": len(attached_paths or []),
        "attachment_paths": list(attached_paths or []),
        "refused_recipients": refused,
    }



def _search_with_free_engines(primary, provider_id, query, limit):
    """Use the selected provider. If it can't answer, the free engines take over for this request."""
    from nullion.public_search_batch import provider_unavailable, search_timeout
    from nullion.research_ranking import on_requested_site, requested_sites

    if provider_unavailable(provider_id):
        search_timeout()
        return search_web(query, limit)
    search_timeout()
    failure = None
    try:
        rows = primary(query, limit)
        # A provider can ignore a site: limit, as the free engines can.
        if sites := requested_sites(query):
            rows = [row for row in rows if on_requested_site(row["url"], sites)]
        if rows:
            return rows
    except Exception as error:
        failure, status = error, getattr(error, "code", None)
        if isinstance(error, urllib.error.HTTPError):
            close_http_error_response(error)
        # Any other failure can be about this query alone.
        if status in {401, 402, 403, 429} or isinstance(status, int) and status >= 500:
            provider_unavailable(provider_id, reason=status)
        elif isinstance(error, OSError) and status is None:
            provider_unavailable(provider_id, reason="timeout" if isinstance(error, TimeoutError) else "network_error")
        logging.getLogger(__name__).info("Public search provider %s failed: %s.", provider_id, status or type(error).__name__)
    try:
        search_timeout()
        return search_web(query, limit)
    except Exception as fallback_error:
        if failure is None:
            return []  # The provider answered that it found nothing.
        raise failure from fallback_error


def plugin_provider_available(*, plugin_name: str, provider_name: str) -> bool:
    """Whether a binding can work here. An unusable one must not hide a connected account's tool."""
    if (plugin_name, provider_name) == ("calendar_plugin", "google_workspace_provider"):
        return _GOOGLE_WORKSPACE_SCRIPT.exists()
    return True


def resolve_plugin_provider_kwargs(*, plugin_name: str, provider_name: str) -> dict[str, object]:
    if plugin_name == "search_plugin":
        from nullion.chat_backend import DDG_SEARCH_URL

        if provider_name == "builtin_search_provider":
            searcher, endpoint = partial(search_web), DDG_SEARCH_URL
        elif provider_name in {"duckduckgo_instant_answer_provider", "duckduckgo_search_provider"}:
            searcher, endpoint = partial(_duckduckgo_instant_answer_search), _INSTANT_SEARCH_URL
        else:
            providers = {
                "brave_search_provider": (_brave_web_search, _BRAVE_SEARCH_URL),
                "google_custom_search_provider": (_google_custom_search, _GOOGLE_SEARCH_URL),
                "google_search_provider": (_google_custom_search, _GOOGLE_SEARCH_URL),
                "perplexity_search_provider": (_perplexity_search, _PERPLEXITY_SEARCH_URL),
            }
            if provider_name not in providers:
                raise ValueError(f"unknown provider binding for search_plugin: {provider_name}")
            primary, endpoint = providers[provider_name]
            searcher = partial(_search_with_free_engines, primary, provider_name)
            searcher.billing_provider = provider_name
        searcher.search_endpoint = endpoint
        return {"web_fetcher": fetch_url_snapshot, "web_searcher": searcher}
    if plugin_name == "email_plugin":
        if provider_name == "google_workspace_provider":
            return {
                "email_searcher": _google_workspace_email_search,
                "email_reader": _google_workspace_email_read,
            }
        if provider_name == "custom_api_provider":
            return {
                "email_searcher": _custom_api_email_search,
                "email_reader": _custom_api_email_read,
            }
        if provider_name == "imap_smtp_provider":
            return {
                "email_searcher": _imap_smtp_email_search,
                "email_reader": _imap_smtp_email_read,
                "email_sender": _imap_smtp_email_send,
            }
        raise ValueError(f"unknown provider binding for email_plugin: {provider_name}")
    if plugin_name == "calendar_plugin":
        if provider_name == "google_workspace_provider":
            return {
                "calendar_lister": _google_workspace_calendar_list,
            }
        raise ValueError(f"unknown provider binding for calendar_plugin: {provider_name}")
    if plugin_name == "media_plugin":
        if provider_name == "local_media_provider":
            return {
                "audio_transcriber": _local_audio_transcribe,
                "image_text_extractor": _local_image_extract_text,
                "image_generator": None
                if _media_capability_disabled("NULLION_IMAGE_GENERATE_ENABLED")
                else _local_image_generate,
            }
        raise ValueError(f"unknown provider binding for media_plugin: {provider_name}")
    raise ValueError(f"unsupported plugin provider resolution: {plugin_name}")


__all__ = ["audio_transcription_ready", "plugin_provider_available", "resolve_plugin_provider_kwargs"]
