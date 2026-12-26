"""Shared browser runtime configuration."""
from __future__ import annotations

import json
import os
import time
from functools import lru_cache
from urllib.parse import parse_qsl, quote_plus, urlsplit
from pathlib import Path

from nullion.runtime_home import nullion_runtime_home


DEFAULT_AGENT_BROWSER_SESSION_ID = "agent-browser-default"

_RECOVERY_TOOLS = frozenset({'browser_open','browser_navigate','browser_extract_text',
    'browser_extract_items','browser_extract_detail','browser_snapshot','browser_find',
    'browser_screenshot','browser_read_pages'})


def browser_recovery_receipts(results):
    """Retain a native choice without copying private source/tool output."""
    receipts = []
    for result in results or ():
        name = result.get('tool_name') if isinstance(result, dict) else getattr(result,'tool_name',None)
        status = result.get('status') if isinstance(result, dict) else getattr(result,'status',None)
        output = result.get('output') if isinstance(result, dict) else getattr(result,'output',None)
        invocation = result.get('invocation_id') if isinstance(result, dict) else getattr(result,'invocation_id',None)
        if name not in _RECOVERY_TOOLS or status != 'failed' or not invocation or not isinstance(output,dict):
            continue
        if (output.get('result_kind')!='user_choice_required' or output.get('failure_reason')!='browser_connection_unavailable'
                or output.get('recovery_tool')!='browser_open' or output.get('requires_user_choice') is not True):
            continue
        options=[{'number':row['number'],'mode':row['mode']} for row in output.get('recovery_options') or ()
            if isinstance(row,dict) and type(row.get('number')) is int and row['number']>0
            and row.get('mode') in {'configured','headless'}]
        if options:
            receipts.append({'invocation_id':invocation,'tool_name':name,'status':'failed','output':{
                'result_kind':'user_choice_required','failure_reason':'browser_connection_unavailable',
                'recovery_tool':'browser_open','requires_user_choice':True,'recovery_options':options}})
    return receipts


def selected_browser_recovery(store, *, reply, conversation_id, parent_turn_id, principal_id):
    """Bind a numeric reply to a native recovery choice, never assistant prose."""
    if not parent_turn_id or len(reply.strip()) > 8:
        return None
    try:
        number = int(reply.strip())
    except ValueError:
        return None
    if number < 1:
        return None
    getter = getattr(store, 'list_recent_conversation_events_after_reset', None)
    if not callable(getter):
        return None
    events = getter(conversation_id, event_type='conversation.chat_turn', limit=25)
    for event in reversed(events):
        if event.get('turn_id') != parent_turn_id:
            continue
        for result in reversed(browser_recovery_receipts(event.get('tool_results'))):
            for option in result['output']['recovery_options']:
                if option['number'] == number:
                    return {'mode':option['mode'], 'source_turn_id':parent_turn_id,
                        'source_invocation_id':result['invocation_id'], 'principal_id':principal_id}
    return None


def local_desktop_resource(endpoint: str) -> str | None:
    '''Canonical lock identity for an ordinary loopback CDP endpoint only.'''
    from urllib.parse import urlsplit
    from .backends.cdp_backend import cdp_endpoint_port

    parsed = urlsplit(endpoint)
    if (parsed.scheme != 'http' or parsed.hostname not in {'127.0.0.1', 'localhost', '::1'}
            or parsed.path not in {'', '/'} or parsed.query or parsed.fragment or parsed.username is not None):
        return None
    return f'http://127.0.0.1:{cdp_endpoint_port(endpoint)}'


def shared_browser_cdp_url() -> str | None:
    """All controllers prefer the configured managed-browser endpoint.

    The older SDK-only setting remains a compatibility fallback when the
    managed browser has no explicit endpoint; it must not override that session.
    """
    legacy = str(os.environ.get("NULLION_BROWSER_USE_CDP_URL") or "").strip()
    return (str(os.environ.get("NULLION_BROWSER_CDP_URL") or "").strip()
        or legacy or "http://127.0.0.1:9222")


def browser_user_data_dir(browser_kind: str) -> Path:
    configured = str(os.environ.get("NULLION_BROWSER_USER_DATA_DIR") or "").strip()
    if configured:
        return Path(configured).expanduser()
    safe_kind = "".join(char if char.isalnum() or char in {"-", "_"} else "-" for char in browser_kind).strip("-")
    return nullion_runtime_home() / "browser-profiles" / (safe_kind or "chrome")


_BROWSER_KINDS = ("chrome", "chromium", "brave", "edge")


def _preferred_browser_kind() -> str | None:
    preferred = os.environ.get("NULLION_BROWSER_PREFERRED", "").strip().lower()
    return preferred if preferred in _BROWSER_KINDS else None


@lru_cache(maxsize=4)
def _search_template(preferences: Path, modified_ns: int):
    data = json.loads(preferences.read_text(encoding="utf-8"))
    provider = data["default_search_provider_data"]["mirrored_template_url_data"]
    if provider.get("search_url_post_params"):
        return None
    return _get_template(provider["url"])


def _get_template(template):
    from nullion.search_coverage import public_source_url

    if not isinstance(template, str) or template.count("{searchTerms}") != 1:
        return None
    target = public_source_url(template)
    if not target or target.scheme != "https":
        return None
    for key, value in parse_qsl(target.query):
        if value == "{searchTerms}" and "{" not in template.replace("{searchTerms}", ""):
            return template, key
    return None


def configured_search_template():
    """Resolve the managed browser's default engine without reading browsing history."""
    kind = _preferred_browser_kind()
    if not kind:
        return None
    prefs = browser_user_data_dir(kind) / "Default" / "Preferences"
    try:
        return _search_template(prefs, prefs.stat().st_mtime_ns)
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return None


def _search_engines():
    """Use only explicitly ordered HTTPS GET templates and the managed profile."""
    engines = {}
    for value in os.environ.get("NULLION_BROWSER_SEARCH_ENGINES", "default").split():
        engine = configured_search_template() if value == "default" else _get_template(value)
        if engine:
            target = urlsplit(engine[0])
            engines.setdefault((target.netloc, target.path, engine[1]), engine)
    return engines.values()


# A search engine that refuses a request keeps refusing for a while. Each further
# refusal doubles the wait, up to an hour. An answer ends it.
SEARCH_REFUSAL_SECONDS = 600
_MAX_REFUSAL_SECONDS = 3600
_refused_until = {}
_refusal_waits = {}


def note_search_refusal(url: str):
    """Remember an engine that answered HTTP 429. Other pages are ignored."""
    if configured_search_term(url):
        engine = urlsplit(url).netloc
        if _refused_until.get(engine, 0) > time.monotonic():
            return  # One batch can carry several refusals. They count once.
        wait = _refusal_waits[engine] = min(_MAX_REFUSAL_SECONDS, _refusal_waits.get(engine, SEARCH_REFUSAL_SECONDS // 2) * 2)
        _refused_until[engine] = time.monotonic() + wait


def note_search_answer(url: str):
    if configured_search_term(url):
        _refusal_waits.pop(urlsplit(url).netloc, None)
        _refused_until.pop(urlsplit(url).netloc, None)


def search_engines_refusing():
    """Whether every configured engine refused recently."""
    now = time.monotonic()
    hosts = {urlsplit(template).netloc for template, _ in _search_engines()}
    return bool(hosts) and all(_refused_until.get(host, 0) > now for host in hosts)


def browser_search_page(query: str, *, after=None):
    """Return the first engine's page for a query, or the one that follows a page already tried.

    Skip an engine that refused recently. When all that are left did, use the
    one whose refusal ends first, so another request never ends this search.
    """
    if not query:
        return None
    pages = [template.replace("{searchTerms}", quote_plus(query)) for template, _ in _search_engines()]
    if after is not None:
        pages = pages[pages.index(after) + 1:] if after in pages else []
    now = time.monotonic()
    # A free engine counts as zero, so the configured order decides between those.
    return min(pages, key=lambda page: max(0, _refused_until.get(urlsplit(page).netloc, 0) - now), default=None)


def untried_search_page(query: str, tried):
    """The first engine that was not asked for this query and did not refuse recently.

    `tried` holds the opened addresses. The same search can be spelled in many ways.
    """
    asked = {urlsplit(url)[:3] for url in tried if isinstance(url, str) and configured_search_term(url) == query}
    now = time.monotonic()
    pages = (template.replace("{searchTerms}", quote_plus(query)) for template, _ in _search_engines())
    return next((page for page in pages if (engine := urlsplit(page))[:3] not in asked
                 and _refused_until.get(engine.netloc, 0) <= now), None)


def web_search_term(url: str):
    """The query of a web search page, also of an engine that is not configured. Never of another service."""
    from nullion.search_coverage import search_term

    paths = {"", *(urlsplit(template).path.rstrip("/") for template, _ in _search_engines())}
    return configured_search_term(url) or (search_term(url) if urlsplit(url).path.rstrip("/") in paths else None)


def configured_search_term(url: str):
    for engine in _search_engines():
        target, page = urlsplit(engine[0]), urlsplit(url)
        if (page.scheme, page.netloc, page.path) == (target.scheme, target.netloc, target.path):
            return dict(parse_qsl(page.query)).get(engine[1])
