"""An opened article keeps its own publication date, apart from its facts, and no other record's date."""
import asyncio
from datetime import date

import pytest
from hypothesis import given, settings, strategies as st

from nullion.plugins.browser_plugin.browser_reads import _structured_page_evidence
from nullion.plugins.browser_plugin.page_metadata import article_publication_date
from nullion.source_context_projection import empty_atomic_text_capture

URL = "https://news.test/記事/1"
PUBLISHED = "2026-12-18T22:54:05.792Z"
ARTICLE = {"open_graph_markup": '<meta property="og:type" content="article">'}


def declared(entities=(), tags=()):
    return article_publication_date(URL, {"entities": list(entities), "tags": list(tags)})


@pytest.mark.parametrize("key", ["url", "page"])
@pytest.mark.parametrize("address", [URL, "/記事/1"])
def test_an_article_names_its_page_in_either_standard_way(key, address):
    assert declared([{"type": ["NewsArticle"], key: address, "datePublished": PUBLISHED}]) == PUBLISHED


@pytest.mark.parametrize("row", [
    {"type": ["NewsArticle"], "url": "https://news.test/other"}, {"type": ["NewsArticle"]}, {"type": ["Comment"], "url": URL},
    {"type": ["BlogPosting"], "url": URL + "#p1"}, {"type": ["NewsArticle"], "page": "#related"}, {"type": ["VideoObject"], "url": URL},
    {"type": ["NewsArticle"], "url": URL + "?page=2"}, {"type": ["NewsArticle"], "url": "//["}, {"type": [], "url": None},
    {"type": ["MusicEvent"], "url": URL}, {"type": ["Article"], "url": "/b", "page": URL},
])
def test_another_record_or_a_part_of_the_page_gives_nothing(row):
    assert declared([{**row, "datePublished": PUBLISHED}]) is None


@pytest.mark.parametrize("value", ["yesterday", "", "12/18", "0001-01-01", "0001-01-01T00:00:00Z", "0001-01-01T00:00:00+02:00",
                                   "9999-12-31T23:59:59-05:00", "2026-13-01"])
def test_an_unreadable_or_placeholder_date_gives_nothing_and_never_raises(value):
    assert declared([{"type": ["Article"], "url": URL, "datePublished": value}]) is declared([], [value]) is None


def test_values_that_disagree_give_nothing():
    row = {"type": ["Article"], "url": URL, "datePublished": PUBLISHED}
    assert declared([row], ["2026-12-18T17:54:05-05:00"]) == "2026-12-18T17:54:05-05:00"
    assert declared([row], ["2026-12-19T22:54:05Z"]) is declared([], [PUBLISHED, "bad"]) is None


def evidence(markup=ARTICLE, tags=(PUBLISHED,), **capture):
    rows = [{"type": ["Article"], "url": URL, "datePublished": PUBLISHED}]
    capture = {"url": URL, "publication_claims": {"entities": rows, "tags": list(tags)}, **markup, **capture}
    found = asyncio.run(_structured_page_evidence(capture, URL))
    assert "publication_claims" not in capture
    return found


def test_only_an_article_keeps_its_publication_date_and_never_as_a_fact():
    found = evidence()
    assert found["article_published_at"] == PUBLISHED and "structured_metadata" not in found
    for markup in ({}, {"open_graph_markup": '<meta property="og:type" content="website">'}):
        assert "article_published_at" not in evidence(markup)
    collection = {"metadata_markup": [
        '<script type="application/ld+json">{"@context":"https://schema.org","@type":"CollectionPage","url":"%s"}</script>' % URL]}
    assert "article_published_at" not in evidence({**ARTICLE, **collection})


def test_an_article_with_only_a_date_is_still_an_empty_page():
    page = {"status": "completed", "read_kind": "text", "page_url": URL,
            "data": {"url": URL, "text": "", "atomic_text_capture": True}}
    before = empty_atomic_text_capture(page["data"])
    assert empty_atomic_text_capture({**page["data"], **evidence()}) == before


@settings(max_examples=120, deadline=None)
@given(st.lists(st.fixed_dictionaries({
    "type": st.lists(st.sampled_from(["NewsArticle", "Event", "WebPage", ""]), max_size=2),
    "datePublished": st.sampled_from([PUBLISHED, "2026-12-18", "2025-01-01", "0001-01-01T00:00:00Z"]) | st.text(max_size=12)}, optional={
    "url": st.sampled_from([URL, URL + "#p1", "https://news.test/2", "//[", "", None]), "page": st.sampled_from([URL, "x", None])}), max_size=5),
    st.lists(st.sampled_from([PUBLISHED, "2026-12-18"]) | st.text(max_size=12), max_size=3))
def test_every_date_is_a_declared_date_of_this_article(rows, tags):
    if value := declared(rows, tags):
        own = [row["datePublished"] for row in rows if "NewsArticle" in row["type"] and URL in (row.get("url"), row.get("page"))]
        assert value in [" ".join(text.split()) for text in (*tags, *own)]
        date.fromisoformat(value[:10])
