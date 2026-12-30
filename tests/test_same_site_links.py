"""Different pages of one site stay reachable without looking like the same link twice."""
import re
from urllib.parse import urlsplit

import pytest
from unittest.mock import patch
from hypothesis import given, settings, strategies as st

from nullion.request_outcomes import _citations_close_list_rows
from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

LINK = re.compile(r"\[([^\]]+)\]\((https://[^)]+)\)")
OWN = "https://www.venue.test/e/1"


def fact(label, value, url):
    return ResearchItemField(label, "fact", value, source_url=url, statement=value)


def own_page(url=OWN):
    return ResearchItemField("Link", "source_link", url, source_url=url, link_authority="item_page")


def links(*fields, **item):
    return LINK.findall(render_research_items((ResearchItem("展示一", OWN, fields, "", **item),)))


@settings(max_examples=60, deadline=None)
@given(st.lists(st.sampled_from([OWN, "https://www.venue.test/today", "https://venue.test/map",
                                 "https://other.test/a", "https://other.test/b"]), min_size=1, max_size=5),
       st.booleans())
def test_each_page_is_linked_once_under_its_own_name(pages, publisher):
    labels = ["Price", "場所", "Hora", "الوقت", "Age"]
    fields = [fact(label, f"value {label}", url) for label, url in zip(labels, pages)]
    shown = links(own_page(), *fields, publisher_site_name="Venue" if publisher else None)
    assert sorted(url for _, url in shown) == sorted({OWN, *pages})
    assert len({label for label, _ in shown}) == len(shown)
    for label, url in zip(labels, pages):
        named = next(text for text, target in shown if target == url)
        assert "test" in named


def test_a_list_page_that_adds_the_price_closes_the_item():
    shown = links(fact("What", "A party", OWN), fact("Price", "Free", "https://www.venue.test/today"), own_page())
    assert shown == [("venue.test", OWN), ("venue.test 2", "https://www.venue.test/today")]


def test_a_second_supporting_page_of_the_site_is_not_shown_under_the_same_name():
    support = "https://www.venue.test/about"
    shown = links(own_page(), ResearchItemField(
        "Venue", "source_link", support, source_url=support, link_authority="supporting_source"))
    assert shown == [("venue.test", OWN), ("venue.test 2", support)]


def test_a_page_is_not_named_after_a_detail_it_does_not_confirm():
    excerpt = ResearchItemField("Price", "fact", None, source_url="https://www.venue.test/today",
                                statement="Ticket prices vary")
    shown = links(own_page(), excerpt, unconfirmed_eligibility=("Price",))
    assert shown == [("venue.test", OWN), ("venue.test 2", "https://www.venue.test/today")]


def test_pages_behind_the_same_detail_have_different_names():
    pages = [f"https://www.venue.test/{name}" for name in ("a", "b", "c")]
    shown = links(own_page(), *(fact("Price", f"${at}", url) for at, url in enumerate(pages)))
    assert shown == [("venue.test", OWN), *zip(("venue.test 2", "venue.test 3", "venue.test 4"), pages)]


def test_further_supporting_pages_have_different_names():
    pages = [f"https://www.venue.test/{name}" for name in ("a", "b")]
    shown = links(own_page(), *(ResearchItemField("Venue", "source_link", url, source_url=url,
                                                  link_authority="supporting_source") for url in pages))
    assert shown == [("venue.test", OWN), *zip(("venue.test 2", "venue.test 3"), pages)]


def test_a_page_keeps_the_sites_name_when_the_item_shows_no_other_link_to_it():
    listing, page = "https://www.venue.test/list", "https://www.venue.test/today"
    rows = tuple(ResearchItem(title, listing, (fact("Dates", title, listing), *extra), "")
                 for title, extra in (("展示一", (fact("Info", "Opens at 10.", page),)), ("展示二", ())))
    text = render_research_items(rows)
    assert "Opens at 10." in text and f"\n[venue.test]({page})" in text and text.count(f"]({listing})") == 1


def test_an_unopened_page_of_the_item_is_the_one_link_of_its_site():
    day, own = "https://other.test/today", "https://other.test/e/1"
    text = render_research_items((
        ResearchItem("展示一", OWN, (fact("Price", "$20", day),), "", listed_url=own),
        ResearchItem("展示二", "https://third.test/a", (fact("Price", "Free", "https://third.test/a"),), "")))
    assert {url for _, url in LINK.findall(text.split("**展示二**")[0])} == {OWN, own}


@pytest.mark.parametrize("label", ["Address", "住所", "Dirección"])
def test_a_listed_place_is_never_linked_to_another_place_or_to_a_search(monkeypatch, label):
    """A directory's page of one place gave the address of another, and two places stood only on a results page."""
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://search.test/find?q={searchTerms}")
    search, own, neighbour = "https://search.test/find?q=x", "https://guide.test/two", "https://guide.test/one"
    text = render_research_items((
        ResearchItem("展示二", search, (fact(label, "2 Main", neighbour),), "", listed_url=own),
        *(ResearchItem(name, search, (fact(label, value, search),), "") for name, value in (("展示三", "3 Main"), ("展示四", "4 Main")))),
        page_titles={neighbour: "展示一"})
    assert [url for _, url in LINK.findall(text)] == [own]
    assert text.count("Only seen in search results") == 2 and all(value in text for value in ("2 Main", "3 Main", "4 Main"))


def test_an_event_of_a_list_links_each_site_once():
    """Two rows of 26 December: the event's page and the list of the same site, and two pages of one venue."""
    day, own = "https://other.test/today", "https://other.test/e/1"
    text = render_research_items((
        ResearchItem("展示一", OWN, (fact("Info", "Dance party", day), fact("Price", "$20", "https://www.venue.test/faq")), "", listed_url=own, listed_url_opened=True),
        ResearchItem("展示二", "https://third.test/a", (fact("Price", "Free", "https://third.test/a"),
            ResearchItemField("Dates", "fact", None, source_url="https://third.test/b", statement="At ten")), "", related_links=("https://more.test/x",))))
    first, second = text.split("**展示二**")
    assert LINK.findall(first) == [("venue.test", OWN), ("other.test", own)]
    # What is not confirmed keeps its page. A related page proves nothing and is left out beside other links.
    assert LINK.findall(second) == [("third.test", "https://third.test/a"), ("third.test 2", "https://third.test/b")]


def test_the_items_own_page_is_named_when_a_detail_already_links_its_site():
    listing, own = "https://other.test/list", "https://other.test/e/1"
    shown = links(fact("Address", "南一条", listing), listed_url=own)
    assert shown == [("venue.test", OWN), ("展示一 · other.test", own), ("other.test", listing)]


PAGES = [OWN, "https://www.venue.test/today", "https://guide.test/list", "https://other.test/a", "https://search.brave.com/search?q=x"]


@settings(max_examples=80, deadline=None)
@given(st.lists(st.tuples(st.sampled_from(PAGES), st.sampled_from([None, OWN, "https://guide.test/one"]),
                          st.lists(st.tuples(st.sampled_from(PAGES), st.sampled_from(["value", "sentence", "open"])), max_size=4)),
                min_size=1, max_size=4), st.booleans())
def test_the_links_of_an_item_stand_on_its_last_line_and_every_site_behind_it_stays(rows, opened):
    items = []
    for at, (source, listed, facts) in enumerate(rows):
        fields = tuple(ResearchItemField(f"L{n}", "fact", None if kind == "open" else f"v{at}{n}", source_url=url,
                                         statement=None if kind == "value" else f"v{at}{n}")
                       for n, (url, kind) in enumerate(facts))
        items.append(ResearchItem(f"展示{at}", source, fields, "", listed_url=listed, listed_url_opened=opened))
    with patch.dict("os.environ", {"NULLION_BROWSER_SEARCH_ENGINES": "https://search.brave.com/search?q={searchTerms}"}):
        text = render_research_items(tuple(items))
    # Two kinds of link can be left out: the list that led to an item's own page on the same site, and in a list of
    # several items a further page of a site that the item already links. An open detail always keeps its page.
    lists = {source for source, listed, _ in rows if listed and listed != source and urlsplit(listed).hostname == urlsplit(source).hostname}
    linked = {url for _, url in LINK.findall(text)}
    # A results page is no link to an item.
    assert PAGES[-1] not in linked
    needed = {url for source, listed, facts in rows for url in (source, listed, *(
        url for url, kind in facts if len(rows) == 1 or kind == "open")) if url} - lists - {PAGES[-1]}
    assert linked >= needed
    assert {urlsplit(url).hostname for url in linked} >= {urlsplit(url).hostname for *_, facts in rows for url, _ in facts} - {"search.brave.com"}
    for block in re.split(r"\n(?=\*\*展示)", text):
        # Below the last item stands what holds for the whole list, such as a link or a mark that all items share.
        block = block.split("\n\n")[0]
        lines = [line for line in block.split("\n") if LINK.search(line)]
        assert not any(re.sub(LINK, "", line).replace("(not opened)", "").strip(" ·") for line in lines)
        assert len(lines) <= 1 or block.rstrip().endswith(lines[-1])
    for index in range(len(rows)):
        block = text.split(f"展示{index}")[1].split("展示")[0].split("\n\n")[0]
        assert len([line for line in block.split("\n") if LINK.search(line)]) <= 1


@pytest.mark.parametrize("opened", [True, False])
def test_an_item_keeps_its_own_page_when_a_detail_names_another_page_of_that_site_first(opened):
    details = (ResearchItemField("Hours", "fact", "9", source_url=PAGES[1]), ResearchItemField("Price", "fact", "5", source_url=OWN))
    text = render_research_items((ResearchItem("展示0", "https://guide.test/list", details, "", listed_url=OWN, listed_url_opened=opened),
                                  ResearchItem("展示1", "https://other.test/a", (), "")))
    assert f"]({OWN})" in text and PAGES[1] not in text


def test_the_saved_bagel_answer_has_one_line_of_links_for_each_place():
    guide, news, older = "https://www.guide.test/best", "https://www.paper.test/2026/named", "https://www.paper.test/2024/chewing-over-change"
    search = "https://www.reviews.test/search?cflt=bagels"
    rows = ((guide, "https://www.reviews.test/biz/broad", None), (news, "https://www.reviews.test/biz/talk", guide),
            (search, "https://www.reviews.test/biz/modern", older), (news, "https://www.tal.test/", older))
    text = render_research_items(tuple(ResearchItem(name, source, (
        *((fact("Why go", f"Reason {name}", why),) if why else ()),
        ResearchItemField("Address", "fact", f"Street {name}", source_url=source)), "", listed_url=own, listed_url_opened=True)
        for name, (source, own, why) in zip("ABCD", rows)))
    assert "Reason B\n- **Address:** Street B\n[paper.test](https://www.paper.test/2026/named) · [reviews.test]" \
           "(https://www.reviews.test/biz/talk) · [guide.test](https://www.guide.test/best)" in text
    # The list that led to a place is not its page, and its own page on that site is linked.
    assert f"Street C\n[reviews.test](https://www.reviews.test/biz/modern) · [paper.test]({older})\n" in text
    assert search not in text


def test_every_app_shows_the_links_of_a_place_on_one_line():
    from nullion.slack_app import _format_slack_reply
    from nullion.telegram_formatting import format_telegram_text

    guide, listing, own = "https://guide.test/best", "https://www.reviews.test/search?cflt=bagels", "https://www.reviews.test/biz/a"
    item = ResearchItem("Bagel A", listing, (fact("Why go", "Small and classic.", guide), fact("Gluten", "Free of it.", "https://paper.test/x"),
        ResearchItemField("Address", "fact", "368 Amsterdam Avenue", source_url=listing)), "", listed_url=own, listed_url_opened=True)
    text = render_research_items((item,))
    for shown in (text, format_telegram_text(text)[0], _format_slack_reply(text)):
        lines = shown.splitlines()
        assert [at for at, line in enumerate(lines) if "https://" in line] == [len(lines) - 1]
        assert all(url in lines[-1].replace("&amp;", "&") for url in (guide, listing, own, "https://paper.test/x"))


A, B = "[a.test](https://a.test/x)", "[b.test](https://b.test/y)"


@pytest.mark.parametrize("row,shown", [
    (f"1. **Hawa {A} (not opened) — 495 Amsterdam.** Closest pick. {B}, {A}", f"1. **Hawa — 495 Amsterdam.** Closest pick. {A} (not opened) · {B} · {A}"),
    (f"- 展示 {A}、午後7時。{B}", f"- 展示、午後7時。 {A} · {B}"),
    (f"- Shop {A} here. [Search results](https://s.test/?q=1)", f"- Shop here. {A} · [Search results](https://s.test/?q=1)"),
    (f"- Open late ({A}, {B}), cash only.", f"- Open late, cash only. {A} · {B}"),
    (f"- First line {A}\n  second line", f"- First line\n  second line {A}"),
    (f"- Place\n  - Hours {A}: 9 to 5\n  - Price {B}: $5", f"- Place\n  - Hours: 9 to 5 {A}\n  - Price: $5 {B}"),
])
def test_a_free_text_list_closes_each_row_with_its_links(row, shown):
    assert _citations_close_list_rows(row) == shown == _citations_close_list_rows(shown)


@pytest.mark.parametrize("answer", [
    f"The rate went up. {A} Stocks fell. {B}", f"- {A}", f"- {A}, {B}", f"- Details {B}\nA line {A} at the margin",
    f"- {A}: calls it the best", f"1. **{A}** – text", f"- one\u2028two\n- {A} last",
    "- [CNN reports](https://a.test/x) that it rained.", f"```\n- code {A} here\n```", "- plain", "", f"| a | {A} b |\n|---|---|\n| c | d |",
])
def test_words_prose_and_code_keep_their_links(answer):
    assert _citations_close_list_rows(answer) == answer


@settings(max_examples=150, deadline=None)
@given(st.lists(st.sampled_from([A, B, f"{A} (not opened)", "word", "語", "(", ")", ",", ".", "**", "\n- ", "\n2. ", "\n  ", "\n\n", "`", " "]), max_size=16))
def test_no_link_and_no_word_is_lost_from_any_text(parts):
    answer = "- " + " ".join(parts)
    shown = _citations_close_list_rows(answer)
    assert {*LINK.findall(shown)} == {*LINK.findall(answer)}
    assert [shown.count(word) for word in ("word", "語")] == [answer.count(word) for word in ("word", "語")]


def test_an_opened_own_page_stays_with_its_item():
    listing = "https://www.venue.test/list"
    opened = ResearchItemField("Link", "source_link", OWN, source_url=OWN, opened_item_link=True)
    text = render_research_items((ResearchItem("展示一", OWN, (fact("Price", "Free", OWN), opened), "", listed_url=listing),
                                  ResearchItem("展示二", "https://other.test/a", (fact("Price", "$5", "https://other.test/a"),), "")))
    assert OWN in text.split("**展示二**")[0]


@pytest.mark.parametrize("own_pages", [True, False])
def test_lists_that_led_to_the_items_own_pages_get_no_link(own_pages):
    lists = [f"https://www.venue.test/list/{n}" for n in (1, 2)]
    text = render_research_items(tuple(ResearchItem(name, source, (fact("Price", f"${n}", source),), "",
        listed_url=f"https://www.venue.test/e/{n}" if own_pages else None) for n, (name, source) in enumerate(zip(("展示一", "展示二"), lists))))
    assert [url for _, url in LINK.findall(text)] == ([f"https://www.venue.test/e/{n}" for n in (0, 1)] if own_pages else lists)


@pytest.mark.parametrize("authority", ["supporting_source", None])
def test_a_list_that_was_asked_for_as_a_source_keeps_its_link(authority):
    lists = [f"https://www.venue.test/list/{n}" for n in (1, 2)]
    text = render_research_items(tuple(ResearchItem(name, source, (fact("Price", f"${n}", source), ResearchItemField(
        "Quelle", "source_link", source, source_url=source, link_authority=authority)), "", listed_url=f"https://www.venue.test/e/{n}")
        for n, (name, source) in enumerate(zip(("展示一", "展示二"), lists))))
    for n, part in enumerate(text.split("**展示二**")):
        assert {url for _, url in LINK.findall(part)} == {lists[n], f"https://www.venue.test/e/{n}"}, text


def test_two_products_of_one_shop_say_what_each_link_opens():
    from nullion.request_outcomes import name_unopened_pages_once

    shop, ranking = "https://shop.test", "https://shop.test/charts/3"
    names = ("Imprimante Été_1", "プリンター二")
    items = tuple(ResearchItem(name, ranking, (ResearchItemField("Prix", "fact", f"{at} €"),), "",
                               listed_url=f"{shop}/p/{at}") for at, name in enumerate(names))
    from nullion.research_presentation import render_research_items

    answer = render_research_items(items, page_titles={ranking: "Meilleures ventes : imprimantes"})
    for at, name in enumerate((r"Imprimante Été\_1", "プリンター二")):
        assert f"[{name} · shop.test]({shop}/p/{at})" in answer, answer
    assert f"[Meilleures ventes : imprimantes · shop.test]({ranking})" in answer and "[shop.test]" not in answer, answer
    shown = name_unopened_pages_once(answer.replace("/p/0)", "/p/0) (not opened)").replace("/p/1)", "/p/1) (not opened)")
                                     .replace(" (not opened) (not opened)", " (not opened)"))
    note = shown.split("\n\n")[-1]
    assert note == "I haven’t opened these pages: Imprimante Été\\_1, プリンター二." and "shop.test" not in note, note
    assert all(shown.count(f"{shop}/p/{at})") == 1 for at in (0, 1)), shown
    # A title that is only the site's name says nothing more.
    assert f"[shop.test]({ranking})" in render_research_items(items, page_titles={ranking: "www.Shop.test"})
