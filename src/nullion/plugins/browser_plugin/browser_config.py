"""Shared browser runtime configuration."""
from __future__ import annotations

import json
import os
import threading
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
def _search_template(preferences: Path, version: tuple[int, int]):
    """None for a profile that names no usable engine. That is remembered too, because every link asks."""
    try:
        data = json.loads(preferences.read_text(encoding="utf-8"))
        provider = data["default_search_provider_data"]["mirrored_template_url_data"]
        return None if provider.get("search_url_post_params") else _get_template(provider["url"])
    except (ValueError, TypeError, KeyError, AttributeError):
        return None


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
        file = prefs.stat()
        return _search_template(prefs, (file.st_mtime_ns, file.st_size))
    except OSError:
        return None


# The browser's own engine first, then others for when it refuses. The last one allows automatic visits to its results.
DEFAULT_SEARCH_ENGINES = ("default https://www.google.com/search?q={searchTerms} https://www.bing.com/search?q={searchTerms} "
                          "https://html.duckduckgo.com/html/?q={searchTerms}")


def _search_engines():
    """Use only explicitly ordered HTTPS GET templates and the managed profile."""
    engines = {}
    for value in (os.environ.get("NULLION_BROWSER_SEARCH_ENGINES") or DEFAULT_SEARCH_ENGINES).split():
        engine = configured_search_template() if value == "default" else _get_template(value)
        if engine:
            target = urlsplit(engine[0])
            engines.setdefault((target.netloc, target.path, engine[1]), engine)
    return engines.values()


# An engine that refuses a search or shows a check rests, for every chat and job of this installation. Web, Telegram and
# the scheduler are programs of their own, so the end of each rest is also kept in a small file.
SEARCH_REST_SECONDS = 900
_refused_until = {}
_rests_read = None
# A results page with only its menu refused nothing. Others are only asked before that engine.
_empty_until = {}
EMPTY_RESULTS_SECONDS = 60


def _rests_file():
    return nullion_runtime_home() / "search-engine-rests.json"


def _read_shared_rests():
    """Take over what another program of this installation noted since the last look."""
    global _rests_read
    file = _rests_file()
    try:
        stamp = str(file), file.stat().st_mtime_ns
        if stamp == _rests_read:
            return
        ahead = time.monotonic() - time.time()
        shared = {str(engine): float(until) + ahead for engine, until in json.loads(file.read_text(encoding="utf-8")).items()}
    except (OSError, ValueError, TypeError, AttributeError):
        return  # Without the file, each program still keeps its own.
    _rests_read = stamp
    for engine, until in shared.items():
        # A clock that was set back must not turn a short rest into a long one.
        _refused_until[engine] = max(_refused_until.get(engine, 0), min(until, time.monotonic() + SEARCH_REST_SECONDS))


def _start_rest(engine: str):
    _read_shared_rests()
    now, wall = time.monotonic(), time.time()
    _refused_until[engine] = now + SEARCH_REST_SECONDS
    file = _rests_file()
    draft = file.with_name(f"{file.name}.{os.getpid()}.{threading.get_ident()}")
    try:
        file.parent.mkdir(parents=True, exist_ok=True)
        draft.write_text(json.dumps({name: wall + until - now for name, until in tuple(_refused_until.items()) if until > now}),
                         encoding="utf-8")
        draft.replace(file)
    except OSError:
        draft.unlink(missing_ok=True)


def search_link_engine(url: str):
    """The configured engine whose own link to a result this is, or None."""
    host = urlsplit(url).netloc
    return host if not configured_search_term(url) and host in {
        urlsplit(template).netloc for template, _ in _search_engines()} else None


def carried_result_url(url: str):
    """The page that a DuckDuckGo result link carries in its own address. Empty for an advertisement."""
    try:
        parsed = urlsplit(url)
    except ValueError:
        return url  # One broken link must not cost the whole results page.
    if parsed.hostname not in (None, "duckduckgo.com", "html.duckduckgo.com"):
        return url
    if parsed.path == "/y.js":
        return ""
    if parsed.path.rstrip("/") == "/l":
        return dict(parse_qsl(parsed.query)).get("uddg", "")
    return url


def note_search_refusal(url: str):
    """Let an engine rest that refused a search, or showed a check behind its link to a result. Other pages are ignored."""
    if configured_search_term(url) or search_link_engine(url):
        _start_rest(urlsplit(url).netloc)


def note_empty_results(url: str):
    """Prefer other engines for a moment after a results page without results."""
    if configured_search_term(url):
        _empty_until[urlsplit(url).netloc] = time.monotonic() + EMPTY_RESULTS_SECONDS


def note_search_answer(url: str):
    _empty_until.pop(urlsplit(url).netloc, None)


def _rest(page: str):
    """The seconds an engine still rests, and those it is only asked after the others. A free one has none."""
    engine, now = urlsplit(page).netloc, time.monotonic()
    return max(0, _refused_until.get(engine, 0) - now), max(0, _empty_until.get(engine, 0) - now)


def search_engines_refusing():
    """Whether every configured engine rests."""
    _read_shared_rests()
    engines = [template for template, _ in _search_engines()]
    return bool(engines) and all(_rest(template)[0] for template in engines)


def browser_search_page(query: str, *, after=None):
    """Return the first engine's page for a query, or the one that follows a page already tried.

    A resting engine comes last. When all that are left rest, use the one that is free first, so another request
    never ends this search.
    """
    if not query:
        return None
    _read_shared_rests()
    pages = [template.replace("{searchTerms}", quote_plus(query)) for template, _ in _search_engines()]
    if after is not None:
        pages = pages[pages.index(after) + 1:] if after in pages else []
    # The configured order decides between free engines.
    return min(pages, key=_rest, default=None)


def untried_search_page(query: str, tried):
    """The first engine that was not asked for this query and does not rest.

    `tried` holds the opened addresses. The same search can be spelled in many ways.
    """
    _read_shared_rests()
    asked = {urlsplit(url)[:3] for url in tried if isinstance(url, str) and configured_search_term(url) == query}
    pages = [template.replace("{searchTerms}", quote_plus(query)) for template, _ in _search_engines()]
    return min((page for page in pages if urlsplit(page)[:3] not in asked and not _rest(page)[0]), key=_rest, default=None)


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
