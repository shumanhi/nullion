"""Runtime policy for public web research tool selection."""

from __future__ import annotations

import os
from typing import Any
from urllib.parse import urlsplit

from nullion.tips import SEARCH_KEY_MISSING_TIP, SEARCH_REFUSED_TIP, claim_setup_tip, format_setup_tip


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


def _search_api_key_missing(settings: Any) -> bool:
    """Whether a search API is selected without its key. Searching in the browser on purpose is no such case."""
    provider = configured_search_provider(settings)
    return ("search_plugin" in (getattr(settings, "enabled_plugins", ()) or ())
            and provider in _API_BACKED_SEARCH_PROVIDERS and not search_provider_has_api_credentials(provider))


def _page_batches(tool_results):
    return [output for row in tool_results or () if isinstance(output := getattr(row, "output", None), dict)
            and output.get("result_kind") == "browser_page_collection"]


def search_rest_note(tool_results) -> str | None:
    """One line for an answer whose planned searches found nothing because every engine rests, so only known sites were read."""
    from nullion.plugins.browser_plugin.browser_config import search_engines_refusing
    from nullion.search_coverage import browser_search_hits, observed_source_urls

    outputs = _page_batches(tool_results)
    planned = any(isinstance(output := getattr(row, "output", None), dict) and output.get("initial_public_search")
                  for row in tool_results or ())
    if (not planned or not any(map(observed_source_urls, outputs)) or not search_engines_refusing()
            or any(True for output in outputs for _ in browser_search_hits(output, include_directories=False))):
        return None
    return "The search engines need a short break, so I only looked on sites I already know."


def search_key_tip(runtime, tool_results, *, settings) -> str | None:
    """The tip about a search API key for this chat answer, if a key would have helped it.

    A key helps when an engine refused a search of this turn, or two showed no result, and none answered one.
    Only the admin's own chat gets the tip, because nobody else can add a key. Jobs have no such actor.
    """
    from nullion.admin_settings import current_settings_actor, setup_tips_enabled
    from nullion.plugins.browser_plugin.browser_config import web_search_term
    from nullion.search_coverage import browser_search_hits

    outputs = _page_batches(tool_results)
    database = getattr(runtime, "checkpoint_path", None)
    if (not outputs or database is None or current_settings_actor() is None or not setup_tips_enabled()
            or not web_access_enabled() or api_backed_search_configured(settings)):
        return None
    searches = [(urlsplit(url).hostname, page) for output in outputs for page in output.get("pages") or ()
                if web_search_term(url := page.get("requested_url") or "")]
    # One empty page can be the honest answer. Two engines without a result are more likely showing check pages.
    fruitless = (any(page.get("status_code") == 429 for _, page in searches)
                 or len({engine for engine, page in searches if page.get("status") == "completed"}) > 1)
    if fruitless and not any(True for output in outputs for _ in browser_search_hits(output, include_directories=False)):
        tip = SEARCH_REFUSED_TIP
    elif _search_api_key_missing(settings):
        tip = SEARCH_KEY_MISSING_TIP
    else:
        return None
    return format_setup_tip(tip) if claim_setup_tip(database, "search_api_key") else None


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
    guidance.append("Cite direct source URLs beside the findings they support.")
    guidance.append(RESEARCH_STOPPING_GUIDANCE)
    return "\n- ".join(guidance)
