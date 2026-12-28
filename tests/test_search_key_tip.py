"""The tip about a search API key: only when it would have helped, only for the admin, and rarely."""
from types import SimpleNamespace

import pytest

from nullion.admin_settings import settings_actor_scope
from nullion.tips import SEARCH_KEY_MISSING_TIP, SEARCH_REFUSED_TIP, format_setup_tip
from nullion.web_research_policy import search_key_tip

ENGINE, SECOND = "https://www.google.com/search?q=", "https://www.bing.com/search?q="


@pytest.fixture
def ask(tmp_path, monkeypatch):
    for name in ("NULLION_SETUP_TIPS_ENABLED", "NULLION_WEB_ACCESS_ENABLED", "NULLION_BRAVE_SEARCH_API_KEY", "BRAVE_SEARCH_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", f"{ENGINE}{{searchTerms}} {SECOND}{{searchTerms}}")

    def ask(*outputs, actor="web:local-operator", provider="builtin_search_provider", database="runtime.db"):
        settings = SimpleNamespace(enabled_plugins=("search_plugin",), provider_bindings=(
            SimpleNamespace(capability="search_plugin", provider=provider),))
        with settings_actor_scope(actor):
            tip = search_key_tip(SimpleNamespace(checkpoint_path=tmp_path / database),
                                 [SimpleNamespace(output=output) for output in outputs], settings=settings)
        assert tip in (None, *map(format_setup_tip, (SEARCH_REFUSED_TIP, SEARCH_KEY_MISSING_TIP)))
        return tip and (SEARCH_KEY_MISSING_TIP if SEARCH_KEY_MISSING_TIP in tip else SEARCH_REFUSED_TIP)
    return ask


def pages(*rows, documents=()):
    return {"result_kind": "browser_page_collection", "documents": list(documents), "pages": [
        {"read_kind": "text", "requested_url": url, "status": status, **({"status_code": code} if code else {})}
        for url, status, code in rows]}


REFUSED = pages((ENGINE + "%E6%9C%AC", "failed", 429))


def answered():
    url = ENGINE + "b"
    return {**pages((url, "completed", None), documents=[{
        "url": url, "status": "completed", "document_title": "b - Search", "text": "Livre", "atomic_text_capture": True,
        "publisher_collection": True, "links": [{"text": "Livre", "url": "https://books.test/1", "listing_content_link": True}]}]),
    }


def test_a_refused_search_brings_the_tip_once(ask):
    assert ask(REFUSED) and not ask(REFUSED)


def test_the_tip_returns_after_the_pause(ask, monkeypatch):
    from datetime import timedelta
    from nullion import tips

    assert ask(REFUSED)
    monkeypatch.setattr(tips, "SETUP_TIP_PAUSE", timedelta(0))
    assert ask(REFUSED)


def test_two_engines_without_any_result_bring_the_tip(ask):
    # Google's check page and an empty page both load with status 200.
    assert ask(pages((ENGINE + "a", "completed", None), (SECOND + "a", "completed", None))) == SEARCH_REFUSED_TIP


@pytest.mark.parametrize("outputs", [
    (pages((ENGINE + "a", "completed", None), (ENGINE + "b", "completed", None)),),  # One engine found nothing.
    (pages((ENGINE + "a", "failed", None), (SECOND + "a", "failed", None)),),  # Both timed out.
    (REFUSED, answered()),  # Another engine answered, so a key would not have changed much.
    (pages((ENGINE + "a", "failed", None)),),  # A busy browser or a timeout is no refusal.
    (pages(("https://shop.test/find?q=a", "failed", 429)),),  # A shop refused, not a search engine.
    # A map never shows search results, so only one engine was empty here.
    (pages(("https://maps.test/place?q=a", "completed", None), (SECOND + "a", "completed", None)),),
    (), (None,)])
def test_no_tip_when_a_key_would_not_have_helped(ask, outputs):
    assert not ask(*outputs) and ask(REFUSED)  # What shows no tip does not start the pause either.


def test_jobs_and_other_people_get_no_tip(ask):
    assert not ask(REFUSED, actor=None) and ask(REFUSED)


def test_the_switch_and_a_working_key_stop_it(ask, monkeypatch):
    monkeypatch.setenv("NULLION_BRAVE_SEARCH_API_KEY", "fixture")
    assert not ask(REFUSED, provider="brave_search_provider")
    monkeypatch.setenv("NULLION_SETUP_TIPS_ENABLED", "false")
    assert not ask(REFUSED)
    monkeypatch.setenv("NULLION_SETUP_TIPS_ENABLED", "true")
    assert ask(REFUSED)


def test_a_database_that_cannot_be_written_never_costs_the_answer(ask):
    assert not ask(REFUSED, database="missing/runtime.db")


def test_a_chosen_search_api_without_its_key_is_named(ask):
    assert ask(answered(), provider="brave_search_provider") == SEARCH_KEY_MISSING_TIP
    assert not ask(REFUSED, provider="brave_search_provider")  # Both share one pause.


def test_a_refusal_comes_before_a_missing_key(ask):
    assert ask(REFUSED, provider="brave_search_provider") == SEARCH_REFUSED_TIP
