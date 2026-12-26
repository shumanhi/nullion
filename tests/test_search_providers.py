"""Search answers whichever provider is selected, and whatever is wrong with it. No request leaves the machine."""
import io
import json
import urllib.error
import urllib.request
from urllib.parse import urlsplit
from uuid import uuid4

import pytest

from nullion import providers
from nullion.tools import ToolInvocation, _build_web_search_handler

HOSTS = {"brave_search_provider": "api.search.brave.com", "google_custom_search_provider": "www.googleapis.com",
         "perplexity_search_provider": "api.perplexity.ai"}
FREE = "https://example.com/free"
QUERY = "新刊 site:example.com"


class Reply(io.BytesIO):
    status, headers = 200, {}


def answer(host, *sites):
    rows = [{"title": "T", "url": f"https://{site}/paid", "link": f"https://{site}/paid", "description": "D",
             "snippet": "D"} for site in sites]
    return Reply(json.dumps({"web": {"results": rows}, "items": rows, "results": rows}).encode())


waits = []


@pytest.fixture
def search(monkeypatch):
    for key in ("BRAVE_SEARCH_API_KEY", "GOOGLE_SEARCH_API_KEY", "GOOGLE_SEARCH_CX", "PERPLEXITY_API_KEY"):
        monkeypatch.setenv(f"NULLION_{key}", "test-value")

    def run(provider, failure, *, free=True, queries=(QUERY,)):
        calls, turn = [], str(uuid4())
        waits.clear()

        def open_url(request, timeout=None, **_):
            host = urlsplit(request.full_url).hostname
            calls.append(host)
            waits.append(timeout)
            if host == HOSTS[provider]:
                if isinstance(failure, int):
                    raise urllib.error.HTTPError(request.full_url, failure, "Refused", {}, io.BytesIO())
                if isinstance(failure, Exception):
                    raise failure
                return failure if isinstance(failure, Reply) else answer(host, *failure)
            if not free:
                raise urllib.error.HTTPError(request.full_url, 429, "Refused", {}, io.BytesIO())
            return Reply(f'<div class="result"><a class="result__a" href="{FREE}">T</a>'
                         '<a class="result__snippet">S</a></div>'.encode())

        monkeypatch.setattr(urllib.request, "urlopen", open_url)
        handler = _build_web_search_handler(providers.resolve_plugin_provider_kwargs(
            plugin_name="search_plugin", provider_name=provider)["web_searcher"])
        result = [handler(ToolInvocation(str(n), "web_search", "operator", {"query": query, "limit": 5},
                                         capsule_id="one", flow_context={"turn_id": turn}))
                  for n, query in enumerate(queries)][-1]
        return result, [row["url"] for row in result.output.get("results", ())], calls

    return run


@pytest.mark.parametrize("provider", HOSTS)
def test_a_working_provider_is_the_only_one_asked(search, provider):
    _, urls, calls = search(provider, ("example.com",))
    assert urls == ["https://example.com/paid"] and calls == [HOSTS[provider]]


@pytest.mark.parametrize("provider", HOSTS)
@pytest.mark.parametrize("failure", [
    400, 401, 402, 403, 429, 500, 503, TimeoutError("slow"), urllib.error.URLError("offline"),
    Reply(b"<html>"), (), ("example.org",),
], ids=lambda value: str(value) if isinstance(value, (int, tuple)) else type(value).__name__)
def test_the_free_engines_answer_when_the_provider_cannot(search, provider, failure):
    result, urls, calls = search(provider, failure)
    assert result.status == "completed" and urls == [FREE]
    assert calls[0] == HOSTS[provider] and set(calls[1:]).isdisjoint(HOSTS.values())
    assert waits[0] <= 10  # A stalled provider leaves half of the 20 seconds to the free engines.


def test_a_failed_provider_is_asked_once_per_request(search):
    _, urls, calls = search("brave_search_provider", 429, queries=[QUERY, "本 site:example.com"])
    assert urls == [FREE] and calls.count(HOSTS["brave_search_provider"]) == 1


def test_a_total_failure_keeps_the_providers_own_status(search):
    result, urls, _ = search("brave_search_provider", 401, free=False)
    assert result.status == "failed" and not urls and result.output["status_code"] == 401


def test_one_rejected_query_does_not_turn_the_provider_off(search):
    _, _, calls = search("brave_search_provider", 422, queries=[QUERY, "本 site:example.com"])
    assert calls.count(HOSTS["brave_search_provider"]) == 2


def test_one_unreadable_link_does_not_lose_the_others(search):
    _, urls, calls = search("brave_search_provider", ("[broken", "example.com"))
    assert urls == ["https://example.com/paid"] and len(calls) == 1


@pytest.mark.parametrize("query, url, kept", [
    ("(site:rei.com OR site:patagonia.com)", "https://www.patagonia.com/a", True),
    ("(site:rei.com OR site:patagonia.com)", "https://other.com/a", False),
    ("site:rei.com, sale", "https://rei.com/a", True), ("site:rei.com,", "https://notrei.com/a", False),
    ("site:*.gov", "https://nih.gov/a", True), ("site:.gov", "https://nih.gov/a", True),
    ("site:.gov", "https://nih.com/a", False), ("site:bücher.de", "https://xn--bcher-kva.de/a", True),
    ("site:xn--bcher-kva.de", "https://www.bücher.de/a", True), ("site:www.rei.com", "https://rei.com/a", True),
    ("site:rei.com/", "https://rei.com", True), ("site:rei.com/Sale", "https://rei.com/sale/x", True),
    ("site:rei.com/*", "https://rei.com/a", True), ("site:rei.com/sale", "https://rei.com/new", False),
    ("site:de.wikipedia.org/wiki/Köln", "https://de.wikipedia.org/wiki/K%C3%B6ln", True),
    ("site:rei.com/sale.", "https://rei.com/sale/x", True), ("OR coat site:rei.com", "https://b.com/a", False),
    # A limit that cannot be read with certainty is not applied.
    ("site:rei.com/*/jackets", "https://rei.com/c/jackets", True), ("site:straße.de", "https://xn--strae-oqa.de/a", True),
    ("site:a.com”", "https://a.com/x", True), ("site:a.com || b", "https://b.com/x", True),
    ("site:a.com,b.com", "https://b.com/a", True), ("site:a.com|site:b.com", "https://b.com/a", True),
    ("site:a.com OR review", "https://b.com/a", True), ("jacket -(site:a.com OR site:b.com)", "https://c.com/a", True),
    ("-site:a.com", "https://c.com/a", True), ("NOT site:a.com", "https://c.com/a", True),
])
def test_common_ways_to_limit_a_search_keep_the_right_results(query, url, kept):
    from nullion.research_ranking import on_requested_site, requested_sites

    sites = requested_sites("jacket " + query)
    assert (not sites or on_requested_site(url, sites)) is kept
