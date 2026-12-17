"""Runtime policy for public web research tool selection."""

from __future__ import annotations

import os
from typing import Any

from nullion.tips import WEB_RESEARCH_SETUP_TIP, setup_tip_instruction


_API_BACKED_SEARCH_PROVIDERS = {
    "brave_search_provider",
    "google_custom_search_provider",
    "google_search_provider",
    "perplexity_search_provider",
}


def _truthy_env(name: str, *, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() not in {"", "0", "false", "no", "off"}


def configured_search_provider(settings: Any) -> str | None:
    for binding in getattr(settings, "provider_bindings", ()) or ():
        if getattr(binding, "capability", None) == "search_plugin":
            provider = str(getattr(binding, "provider", "") or "").strip()
            return provider or None
    return None


def search_provider_has_api_credentials(provider_name: str | None) -> bool:
    provider = str(provider_name or "").strip()
    if provider == "brave_search_provider":
        return bool(os.environ.get("NULLION_BRAVE_SEARCH_API_KEY") or os.environ.get("BRAVE_SEARCH_API_KEY"))
    if provider in {"google_custom_search_provider", "google_search_provider"}:
        api_key = os.environ.get("NULLION_GOOGLE_SEARCH_API_KEY") or os.environ.get("GOOGLE_SEARCH_API_KEY")
        cx = os.environ.get("NULLION_GOOGLE_SEARCH_CX") or os.environ.get("GOOGLE_SEARCH_CX")
        return bool(api_key and cx)
    if provider == "perplexity_search_provider":
        return bool(os.environ.get("NULLION_PERPLEXITY_API_KEY") or os.environ.get("PERPLEXITY_API_KEY"))
    return False


def web_access_enabled() -> bool:
    return _truthy_env("NULLION_WEB_ACCESS_ENABLED", default=True)


def api_backed_search_configured(settings: Any) -> bool:
    if not web_access_enabled():
        return False
    provider = configured_search_provider(settings)
    return provider in _API_BACKED_SEARCH_PROVIDERS and search_provider_has_api_credentials(provider)


def direct_web_fetch_enabled(settings: Any) -> bool:
    if not web_access_enabled():
        return False
    override = os.environ.get("NULLION_DIRECT_WEB_FETCH_ENABLED")
    if override is None:
        return False
    return _truthy_env("NULLION_DIRECT_WEB_FETCH_ENABLED")


def browser_disabled() -> bool:
    return not _truthy_env("NULLION_BROWSER_ENABLED", default=True)


def preferred_browser_backend_from_env() -> str | None:
    if browser_disabled():
        return None
    preferred = os.environ.get("NULLION_BROWSER_PREFERRED", "").strip().lower()
    if preferred not in {"chrome", "chromium", "brave", "edge"}:
        return None
    plugin_names: set[str] = set()
    for env_name in ("NULLION_ENABLED_PLUGINS", "NULLION_PLUGINS"):
        plugin_names.update(
            part.strip().lower()
            for part in os.environ.get(env_name, "").split(",")
            if part.strip()
        )
    if plugin_names.intersection({"browser", "browser_plugin"}):
        return "auto"
    return None


def should_register_search_plugin(settings: Any) -> bool:
    return api_backed_search_configured(settings)


def default_browser_backend_for_web_research(settings: Any) -> str | None:
    if not web_access_enabled():
        return None
    if browser_disabled():
        return None
    if direct_web_fetch_enabled(settings):
        return None
    return "playwright"


def search_setup_needed(settings: Any) -> bool:
    """Distinguish a missing key from intentionally browser-only research."""
    provider = configured_search_provider(settings)
    return (web_access_enabled() and "search_plugin" in (getattr(settings, "enabled_plugins", ()) or ())
            and provider in _API_BACKED_SEARCH_PROVIDERS and not search_provider_has_api_credentials(provider))


def format_web_research_guidance(*, tool_registry: Any, settings: Any) -> str | None:
    from nullion.reasoning_guidance import RESEARCH_STOPPING_GUIDANCE
    # The registry is authoritative. A saved key can outlive the grant to use it.
    available = {getattr(spec, "name", "") for spec in getattr(tool_registry, "list_specs", tuple)()}
    if not available.intersection({"browser_navigate", "browser_read_pages", "web_search", "web_fetch"}):
        return None
    readers = [name for name in ("browser_read_pages", "browser_navigate", "browser_extract_text",
                                  "browser_screenshot", "web_fetch") if name in available]
    guidance = ["Public web research mode:"]
    if "web_search" in available:
        guidance.append("Use web_search for source discovery.")
    if readers:
        guidance.append(f"Use {', '.join(readers)} for page evidence.")
    if "browser_read_pages" in available:
        guidance.append("Capture discovery links as items and read relevant destinations together. "
                        "If discovery returns no usable leads, try a different source.")
    if not available.intersection({"web_search", "web_fetch"}) and search_setup_needed(settings):
        guidance.append("The selected search API is configured without usable API credentials. When browser research "
                        f"is used for the final answer, {setup_tip_instruction(WEB_RESEARCH_SETUP_TIP)}")
    guidance.append("Cite direct source URLs beside the findings they support.")
    guidance.append(RESEARCH_STOPPING_GUIDANCE)
    return "\n- ".join(guidance)
