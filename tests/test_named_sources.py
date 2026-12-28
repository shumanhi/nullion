"""An answer says which named services or sites none of its items came from."""
from types import SimpleNamespace

import pytest

from nullion.request_outcomes import apply_scope
from nullion.research_item_review import fewer_than_asked, sources_without_items
from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

ASK = "Any new movies on netflix or amazon prime"
TWO = [{"quote": "netflix", "name": "Netflix"}, {"quote": "amazon prime", "name": "Prime Video"}]


def plan(sources, request=ASK, outcomes=None, **extra):
    return apply_scope(outcomes or {}, {"required_outcomes": [{"id": "list", "description": "List", "itemized": {
        "allow_alternative_items": True, "timing": [], "answer": {"id": "why", "label": "Why", "presentation": "synthesis"},
        "fields": [], "named_sources": sources, **extra}}]}, [], user_message=request)


def item(text=None, url="https://guide.test/list", outcome="list"):
    fields = (ResearchItemField("Streaming on", "fact", text),)
    return SimpleNamespace(outcome_id=outcome, presentation=ResearchItem("Film", url, fields, ""))


@pytest.mark.parametrize("items,missing", [
    ([item("Netflix")], ("Prime Video",)),
    ([item("Netflix"), item("Included with Prime Video")], ()),
    ([item("Netflix"), item("Amazon Prime")], ()),
    ([item("Netflix"), item(url="https://www.primevideo.com/detail/1")], ()),
    ([item(url="https://about.netflix.com/news")], ("Prime Video",)),
    # An item from an unknown place proves nothing about either service.
    ([item("Primetime TV")], ()), ([item("Netflix"), item("Cinemas")], ()), ([item(None)], ()),
    ([item("Netflix, Prime")], ()), ([item("Netflix"), item("Streaming on Prime")], ()),
    # Another list in the same answer can have it.
    ([item("Netflix"), item("Prime Video", outcome="other")], ()),
    ([item("Netflix"), item("Prime Video", outcome="unplanned")], ()),
    # Any trace keeps a service out, in a long sentence or in another script.
    ([item("Netflix"), item("A quiet family story that critics liked, now on Netflix and also on Prime at no extra cost")], ()),
    ([item("Netflix / PrimeVideo")], ()), ([item("Netflix、アマゾンプライム"), item("Netflix"), item("Prime")], ()),
    # Nothing shown at all has its own message.
    ([], ()), ([item("Netflix", outcome="unplanned")], ()),
])
def test_a_named_source_without_items_is_reported(items, missing):
    outcomes = {**plan(TWO), "other": plan(TWO)["list"]}
    assert sources_without_items(outcomes, items) == missing
    answer = render_research_items(tuple(row.presentation for row in items), empty_sources=missing)
    assert ("no picks from" in answer) is bool(missing) and all(name in answer for name in missing)


@pytest.mark.parametrize("sources,request_text,kept", [
    (TWO, ASK, 2), (TWO[:1], ASK, 0), ("bad", ASK, 0), (TWO, "Any new movies on netflix", 0), ([TWO[0], TWO[0]], ASK, 0),
    ([{"quote": "青空書店", "name": "青空書店"}, {"quote": "星屋", "name": "星屋"}], "青空書店か星屋で本を探して", 2),
])
def test_only_two_or_more_named_sources_are_kept(sources, request_text, kept):
    stored = plan(sources, request_text)
    assert len(stored["list"]["itemized"].get("named_sources", ())) == kept
    # A resent plan cannot add or drop one.
    for resent in ([], TWO):
        assert plan(resent, request_text, stored) == stored


def test_a_fixed_comparison_has_no_source_check():
    assert "named_sources" not in plan(TWO, allow_alternative_items=False)["list"]["itemized"]


@pytest.mark.parametrize("names,text,url", [
    (("Netflix", "Apple TV+"), "TV-MA", "https://guide.test/a"),
    (("Netflix", "Prime Video"), "Video", "https://guide.test/a"),
    (("Best Buy", "Walmart"), "Best for travel", "https://guide.test/a"),
    (("Home Depot", "Lowe's"), "Home use", "https://guide.test/a"),
    (("Netflix", "Prime Video"), None, "https://www.primetimer.com/a"),
    (("Netflix", "Apple TV+"), "Netflix, AppleTV+", "https://guide.test/a"),
    (("Netflix", "プライム"), "Netflix、プライムビデオ", "https://guide.test/a"),
    (("X", "Reddit"), "A post that Reddit users shared", "https://x.com/a"),
])
def test_an_ordinary_word_or_a_mention_never_becomes_a_claim(names, text, url):
    outcomes = plan([{"quote": name, "name": name} for name in names], f"Look on {names[0]} and {names[1]}")
    assert sources_without_items(outcomes, [item(text, url)]) == ()


@pytest.mark.parametrize("names,urls,missing", [
    (("nytimes.com", "bbc.com"), ("https://www.nytimes.com/a", "https://www.bbc.com/b"), ("bbc.com",)),
    (("Disney+", "Hulu"), ("https://www.disneyplus.com/a", "https://www.hulu.com/b"), ()),
    (("Hacker News", "GitHub Trending"), ("https://news.ycombinator.com/item", "https://github.com/trending"), ()),
])
def test_a_page_on_the_named_site_counts(names, urls, missing):
    outcomes = plan([{"quote": name, "name": name} for name in names], f"Look on {names[0]} and {names[1]}")
    assert sources_without_items(outcomes, [item(url=url) for url in urls]) == ()
    assert sources_without_items(outcomes, [item(url=urls[0])]) == missing


@pytest.mark.parametrize("extra, stated, number", [
    ({"requested_count": {"count": 3, "quote": "three"}}, True, 3),
    ({"requested_count": {"count": 3, "quote": "5"}}, None, 3),
    ({}, None, 3),
])
def test_only_a_number_from_the_request_is_the_users_number(extra, stated, number):
    request = "Pick three new movies on netflix"
    stored = plan([], request, **extra)
    goal = stored["list"]["itemized"]
    assert (goal.get("minimum_stated"), goal["minimum"]) == (stated, number)
    # It stays with the goal when the plan is sent again.
    assert plan([], request, stored)["list"]["itemized"].get("minimum_stated") == stated
    # A follow-up receives the saved goal as it is.
    assert apply_scope(stored, {}, [], user_message="and what about July?")["list"]["itemized"].get("minimum_stated") == stated


def test_an_answer_says_how_many_of_the_asked_number_it_has():
    shown = (item("Netflix").presentation,) * 2
    assert "**Found:** 2/3" in render_research_items(shown, fewer_than_asked=((2, 3),))
    assert "**Found:**" not in render_research_items(shown)


@pytest.mark.parametrize("goal, request_text, counted", [
    ({"minimum": 24}, "Öffnungszeiten von Nordhaus, Südhaus, Westhaus", ((2, 24),)),  # The user listed the entries.
    ({"minimum": 24}, "Öffnungszeiten von Nordhaus und den anderen", ()),
    ({"minimum": 5}, "Öffnungszeiten aller Häuser", ()),  # Nullion counted them itself.
    ({"minimum": 5, "one_item_per_explicit_url": True}, "", ((2, 5),)),
    ({"minimum": 2}, "Nordhaus, Südhaus", ()), ({}, "Nordhaus, Südhaus", ()),
    ({"minimum": 3, "allow_alternative_items": True}, "Nordhaus, Südhaus", ()),  # Nullion chose this number.
    ({"minimum": 3, "allow_alternative_items": True, "minimum_stated": True}, "drei Häuser", ((2, 3),)),
    ({"minimum": 3, "requested_subjects": [{}, {}, {}]}, "Nordhaus, Südhaus", ()),  # These are named one by one.
])
def test_a_shorter_list_is_counted_against_the_asked_number(goal, request_text, counted):
    outcomes = {"list": {"itemized": goal}, "empty": {"itemized": {"minimum": 5}}}
    shown = [SimpleNamespace(outcome_id="list", presentation=ResearchItem(name, "https://guide.test/list", (), ""))
             for name in ("Nordhaus", "Südhaus")]
    assert fewer_than_asked(outcomes, shown, request_text) == counted
