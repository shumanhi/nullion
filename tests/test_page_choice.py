"""Which of the opened pages the answer step sees when not all of them fit."""
import pytest

from nullion.page_answer import PageEvidence
from nullion.retained_work_context import _document_captures
from nullion.tools import ToolResult


def document(url, text, links=()):
    return {"url": url, "document_title": "Page", "atomic_text_capture": True, "truncated": False,
            "text": text, "text_length": len(text), "links": list(links)}


def read(number, *documents):
    return ToolResult(invocation_id=f"read-{number}", tool_name="browser_read_pages", status="completed", error=None, output={
        "result_kind": "browser_page_collection", "documents": list(documents),
        "pages": [{"status": "completed", "read_kind": "text", "page_url": page["url"]} for page in documents]})


def packet(*documents, reads=None, room=12000, request="", **_):
    evidence = PageEvidence(reads or [read(1, *documents)], limit=room, request=request)
    return len(evidence.message()), {row.url: {"text_windows": [{"value": row.parts[0][1][:row.shown]}]} for row in evidence.pages}


SEARCHES = [
    ("new science fiction books December 2026",
     ["Science Fiction Books Arriving in December 2026", "New Science Fiction and Fantasy Books, December 2026"],
     ["Science Journal", "NEW Definition & Meaning", "Fiction or fact", "Books and pens store"]),
    ("科幻 小说 新书 十二月", ["十二月 科幻 小说 新书", "科幻 小说 新书 推荐 十二月"], ["小说 词典", "十二月 天气", "推荐 商店", "科幻 是什么"]),
    # As people write it, without spaces between the words.
    ("十二月有什么新的科幻小说", ["2026年12月科幻小说新书推荐", "新的科幻小说十二月书单"], ["天气预报", "小说词典", "新的商店", "什么是书"]),
    ("12月の新刊SF小説", ["SF小説の新刊一覧（12月）", "新刊のSF小説まとめ"], ["天気予報", "小説とは", "新着情報", "月の満ち欠け"]),
    ("nouveaux romans policiers décembre", ["Romans policiers : les nouveaux de décembre", "Décembre : nouveaux romans policiers"],
     ["Romans, définition", "Météo de décembre", "Nouveaux magasins", "Policiers municipaux"]),
]
SITES = ("shop.test", "words.test", "journal.test", "weather.test")


def page(url, title, *, dates=0):
    body = [title, *(f"{title}. Sentence {n} of this page goes on for a while." for n in range(120))]
    links = [{"text": f"Story {n} of {title}", "url": f"{url}/story-{n}", "heading_link": True} for n in range(dates)]
    for n, link in enumerate(links):
        body[1:1] = [f"December {n + 1}, 2026", link["text"]]
    return {**document(url, "\n".join(body), links), "document_title": title}


def results(query, monkeypatch):
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://find.test/?q={searchTerms}")
    from urllib.parse import quote

    return {**page(f"https://find.test/?q={quote(query)}", f"{query} - Find"), "publisher_collection": True}


def text_room(pages, url):
    return sum(len(window["value"]) for window in pages[url]["text_windows"])


@pytest.mark.parametrize("query, wanted, unrelated", SEARCHES)
@pytest.mark.parametrize("last", ["wanted", "unrelated"])
def test_the_best_match_keeps_its_room_whenever_it_was_read(monkeypatch, query, wanted, unrelated, last):
    good = [page(f"https://good.test/{n}", title) for n, title in enumerate(wanted)]
    # Some of the unrelated pages list many dates, as a journal does.
    others = [page(f"https://{SITES[n % 4]}/{n}", f"{unrelated[n % 4]} {n}", dates=16 * (n % 4 == 0)) for n in range(24)]
    batches = [[results(query, monkeypatch)], good, *(others[n:n + 8] for n in range(0, 24, 8))]
    if last == "wanted":
        batches[1:] = batches[:0:-1]
    size, pages = packet(request=query, reads=[read(n, *batch) for n, batch in enumerate(batches)], room=80_000)
    assert {item["url"] for item in good} <= set(pages)
    # A page shown whole can still be shorter than an unrelated one.
    whole = {item["url"]: len(item["text"]) for item in good}
    others_room = max(text_room(pages, url) for url in pages if "good.test" not in url)
    assert all(text_room(pages, url) >= min(size, others_room) for url, size in whole.items())


def test_a_page_without_a_title_counts_as_a_middling_one(monkeypatch):
    query, wanted, _ = SEARCHES[0]
    untitled = page("https://good.test/0", wanted[0])
    del untitled["document_title"]
    # All others match equally well. The newest page wins among equals.
    others = [page(f"https://{SITES[n % 4]}/{n}", "Science fiction") for n in range(24)]
    batches = [[results(query, monkeypatch)], *(others[n:n + 8] for n in range(0, 24, 8)), [untitled]]
    _, pages = packet(request=query, room=80_000, reads=[read(n, *batch) for n, batch in enumerate(batches)])
    assert untitled["url"] in pages


def test_pages_that_all_fit_are_all_shown(monkeypatch):
    query, wanted, unrelated = SEARCHES[0]
    good = [page(f"https://good.test/{n}", title) for n, title in enumerate(wanted)]
    others = [page(f"https://{SITES[n]}/{n}", title) for n, title in enumerate(unrelated)]
    _, pages = packet(request=query, reads=[read(0, results(query, monkeypatch)), read(1, *good), read(2, *others)], room=80_000)
    assert len(pages) == 7


DETAILS = [f"Detail {n}" for n in range(100)]
SHOP = "https://shop.test/"


def item(address, *top, title="Spool"):
    text = "\n".join([title, *top, *DETAILS])
    return {**document(SHOP + address, text), "document_title": title, "observed_title": title, "observed_text": text}


def repeats(old, new):
    from nullion.retained_work_context import _near_repeats

    captures = list(_document_captures([read(1, new), read(0, old)], include_siblings=True))
    found = _near_repeats(captures)
    return [n for n, page in enumerate(captures) if page.key in found]


def test_a_repeat_is_recognized_by_its_text():
    assert repeats(item("a", "$39.99"), item("a", "$39.99")) == [1]
    assert repeats(item("a#reviews", "$39.99"), item("a", "$39.99", "In stock")) == [1]
    # The page was replaced by another one.
    assert repeats(item("a"), {**document(SHOP + "a", "Something else"), "document_title": "Spool"}) == []
    # An address that cannot be parsed is still only text here.
    assert repeats({**item("a"), "url": "http://[bad/a"}, {**item("a"), "url": "http://[bad/b"}) == [1]


LINKS = [{"text": f"Lamp {n}", "url": f"{SHOP}lamp/{n}"} for n in range(12)]


@pytest.mark.parametrize("old, new", [
    (item("a", "$39.99"), item("a", "$39.99")),
    (item("a", "$39.99"), item("a", "Loading")), (item("a", "$39.99"), item("a")), (item("a", "39元"), item("a", "49元")),
    (item("a", "Black", "$39.99"), item("a", "White", "$29.99")),
    (item("a", "Friday 25", "7:15 PM"), item("a", "Saturday 26", "9:30 PM")),
    (item("a") | {"table_text": "Size\tPrice\nS\t$39.99"}, item("a")),
    (item("a") | {"links": LINKS}, item("a")),
    (item("a") | {"links": LINKS}, item("a") | {"links": [{**link, "url": link["url"] + "?qid=2"} for link in LINKS]})])
def test_every_read_of_a_page_is_shown_when_there_is_room(old, new):
    """An answer rested on the read that a click made. Reading the page again hid it, and the price was lost."""
    pages = PageEvidence([read(0, old), read(1, new)]).pages
    # The same page twice, with the same text and links, is one page.
    same = old["text"] == new["text"] and old["links"] == new["links"] and old.get("table_text") == new.get("table_text")
    assert {page_.invocation_id for page_ in pages} == ({"read-1"} if same else {"read-0", "read-1"})


# Two items can differ in one line only, in any language, or in nothing but the order.
@pytest.mark.parametrize("first, second", [
    (["$39.99"], ["$29.99"]), (["39元"], ["49元"]), (["价格39元"], ["价格49元"]), (["CHF39"], ["CHF49"]), (["Rs399"], ["Rs499"]),
    (["39kr"], ["49kr"]), (["12月25日"], ["12月26日"]), (["1kg"], ["2kg"]), (["三十九元"], ["四十九元"]), (["٣٩ ر.س"], ["٤٩ ر.س"]),
    (["Black"], ["White"]), (["In stock"], ["Sold out"]), (["Sold by Alpha"], ["Sold by Beta"]), ([], ["Ausverkauft"]),
    (["$39.99", "Related", "$29.99"], ["$29.99", "Related", "$39.99"])])
@pytest.mark.parametrize("addresses", [("a", "b"), ("a?item=1", "a?item=2"), ("a#/item/1", "a#/item/2"), ("a#!1", "a#!2")])
def test_two_items_that_look_alike_are_both_shown(first, second, addresses):
    pair = [item(address, *top) for address, top in zip(addresses, (first, second))]
    assert repeats(*pair) == [1]
    _, pages = packet(reads=[read(n, page_) for n, page_ in enumerate(pair)], room=80_000)
    assert set(pages) == {page_["url"] for page_ in pair}
    for page_, top in zip(pair, (first, second)):
        shown = "".join(window["value"] for window in pages[page_["url"]]["text_windows"])
        assert all(line in shown for line in top)


def test_pages_with_another_title_or_site_do_not_look_alike():
    assert repeats(item("a"), item("b", title="Spool, white")) == []
    assert repeats(item("a"), {**item("a"), "url": "https://other.test/a"}) == []
    untitled = [{**item(address), "document_title": ""} for address in "ab"]
    assert repeats(*untitled) == []


def test_a_look_alike_comes_after_good_pages_and_before_unrelated_ones(monkeypatch):
    query = "spool filament"
    twins = [item(f"twin/{n}", price, title="Spool filament") for n, price in enumerate(("39元", "49元"))]
    good = [page(f"https://good.test/{n}", f"Filament spool number {n}") for n in range(3)]
    others = [page(f"https://{SITES[n % 4]}/{n}", f"Weather {n}") for n in range(32)]
    reads = [read(n, *batch) for n, batch in enumerate(
        [[results(query, monkeypatch)], twins, good, *(others[n:n + 8] for n in range(0, 32, 8))])]
    omitted = []
    _, pages = packet(request=query, reads=reads, room=80_000, omitted_opened_documents=omitted)
    assert {page_["url"] for page_ in (*twins, *good)} <= set(pages)
    # Two more good pages than there is room for: now the look-alike waits, and is still listed.
    good += [page(f"https://good.test/{n}", f"Filament spool number {n}") for n in range(3, 30)]
    reads = [read(0, results(query, monkeypatch)), read(1, *twins), *(read(n + 2, *good[n * 8:n * 8 + 8]) for n in range(4))]
    omitted = []
    _, pages = packet(request=query, reads=reads, room=80_000, omitted_opened_documents=omitted)
    # No page that was opened is lost. The better ones get more room.
    assert {page_["url"] for page_ in (*twins, *good)} <= set(pages) and not omitted


@pytest.mark.parametrize("length", [16000, 20000])
@pytest.mark.parametrize("unrelated", [0, 24])
def test_a_page_with_a_huge_address_does_not_push_out_the_others(monkeypatch, length, unrelated):
    query, wanted, _ = SEARCHES[0]
    huge = page("https://good.test/big?" + "x" * length, query)
    good = [page(f"https://good.test/{n}", title) for n, title in enumerate(wanted)]
    others = [page(f"https://{SITES[n % 4]}/{n}", f"Weather {n}") for n in range(unrelated)]
    batches = [[results(query, monkeypatch)], [huge], good, *(others[n:n + 8] for n in range(0, unrelated, 8))]
    _, pages = packet(request=query, reads=[read(n, *batch) for n, batch in enumerate(batches)], room=80_000)
    assert {page_["url"] for page_ in good} <= set(pages)
    assert len(pages) >= (15 if unrelated else 3)


def test_the_room_that_is_left_goes_to_better_pages():
    """A short results page slipped in behind a long address and took text from the best page."""
    from nullion.retained_work_context import _fit_document_captures

    long = [page(f"https://good.test/{n}?" + "x" * 2500, f"Lamp {n}") for n in range(12)]
    captures = list(_document_captures([read(0, page("https://find.test/", "Results"), *long)], include_siblings=True))
    fit = {capture.key: 0 if capture.url == "https://find.test/" else 5 for capture in captures}
    kept = _fit_document_captures(captures, remaining=16000, requested=set(), follow_ups=(), fit=fit, alike=set())
    assert 3 <= len(kept) < 12 and all(capture.url.startswith("https://good.test/") for capture in kept)


@pytest.mark.parametrize("count, length", [(1, 0), (8, 0), (1, 300), (1, 500), (1, 900), (1, 1500), (3, 500)])
def test_a_requested_page_keeps_room_for_its_text(monkeypatch, count, length):
    """A shop's link with tracking is long. It once left no packet at all."""
    query, wanted, _ = SEARCHES[0]
    asked = [page(f"https://asked.test/{n}?{'x' * length}", "Start") for n in range(count)]
    good = [page(f"https://good.test/{n}", title) for n, title in enumerate(wanted)]
    others = [page(f"https://{SITES[n % 4]}/{n}", f"Weather {n}") for n in range(24)]
    batches = [asked, [results(query, monkeypatch)], good, *(others[n:n + 8] for n in range(0, 24, 8))]
    urls = tuple(page_["url"] for page_ in asked)
    _, pages = packet(request=query, reads=[read(n, *batch) for n, batch in enumerate(batches)], room=80_000,
                      required_document_urls=urls)
    assert min(text_room(pages, url) for url in urls) >= 600


def test_repeated_items_wait_for_every_other_item(monkeypatch):
    """One product page opened three times took the room for the prices of all products."""
    query = "spool filament"
    colours = ("black", "white", "red", "blue", "green", "grey", "pink", "gold")
    items = [page(f"{SHOP}{name}?ref={visit}{'x' * 400}", f"Spool filament {name}") for visit in range(3) for name in colours]
    batches = [[results(query, monkeypatch)], items[:8], items[8:16], items[16:], [page(SHOP, "Home")]]
    _, pages = packet(request=query, reads=[read(n, *batch) for n, batch in enumerate(batches)], room=80_000)
    assert {f"{SHOP}{name}?ref=2" for name in colours} <= {url.split("x")[0] for url in pages}


def test_every_cinema_of_the_newest_read_keeps_its_place(monkeypatch):
    def cinema(name):
        rows = [f"Film {n}\n{hour}:15 PM" for n, hour in enumerate(range(1, 9))]
        links = [{"text": f"{hour}:15 PM", "url": f"https://{name}.test/buy/{n}"} for n, hour in enumerate(range(1, 9))]
        return page(f"https://{name}.test/times", "Showtimes") | {
            "text": "\n".join(["Friday, December 25, 2026", *rows]), "links": links}

    query = "films in town"
    others = [page(f"https://{SITES[n % 4]}/{n}", f"Films in town {n}") for n in range(24)]
    batches = [[cinema("oldest")], [results(query, monkeypatch)], [cinema("north"), cinema("south")],
               *(others[n:n + 8] for n in range(0, 24, 8))]
    _, pages = packet(request=query, reads=[read(n, *batch) for n, batch in enumerate(batches)], room=80_000)
    assert {"https://north.test/times", "https://south.test/times"} <= set(pages)
