"""An item chosen from its own page keeps the price in the list row whose link opened that page."""
import pytest
from hypothesis import given, settings, strategies as st

from nullion.request_outcomes import register_field_reference
from nullion.tools import ToolResult
from tests.test_linked_list_records import LABELS, SHOP, packet, read, shop

COUNT = 6


def shown(picked, cited, landings, *, label=LABELS[0], hide_link=False, status="completed", same_name=False, share_link=(),
          own_links=None):
    """The price of an item picked on page ``picked`` and cited from list row ``cited``.

    ``landings`` maps a row to every address its link led to. The site adds to an address on opening.
    The rows in ``share_link`` all use the link of the first one, as a shop's variants can.
    ``own_links`` marks each row's rating and price links, and can add a picture link in the row's card.
    """
    listing = shop(COUNT, label=label)
    if own_links:
        for link in listing["links"]:
            link["listing_content_link"] = True
    if own_links == "picture":
        cards = [{**link, "navigation_card": number} for number, link in enumerate(listing["links"]) if link.get("heading_link")]
        cards = {card["url"]: card["navigation_card"] for card in cards}
        listing["links"] = [{**link, "navigation_card": cards[link["url"]]} for link in listing["links"]] + [
            {"text": "", "url": url, "heading_link": True, "navigation_card": card} for url, card in cards.items()]
    for link in listing["links"]:
        if int(link["url"].rsplit("/", 1)[1]) in share_link:
            link["url"] = f"https://shop.test/item/{share_link[0]}"
    names = [link["text"] for link in listing["links"] if link.get("heading_link")]
    page = landings[picked][0]
    title = names[cited] if same_name else names[picked]
    opened = {"url": page, "document_title": title, "observed_title": title, "text": "", "atomic_text_capture": True}
    visits = [(n, address) for n, addresses in landings.items() for address in addresses]
    opening = ToolResult("opened", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "documents": [opened, *({"url": address, "text": "x"} for _, address in visits if address != page)],
        "pages": [{"status": status, "read_kind": "text", "requested_url": f"https://shop.test/item/{n}", "page_url": address}
                  for n, address in visits]})
    first, evidence = read(1, listing), PublicationEvidence()
    first.output["pages"][0]["requested_url"] = SHOP
    row = packet(reads=[first], evidence=evidence)[1][SHOP]["linked_listing_records"][cited]
    heading = register_field_reference(opening, "/documents/0/observed_title", title, publication=evidence)
    evidence.admit([heading, EvidenceReference(row["record_evidence_ref"]),
                    *(() if hide_link else (EvidenceReference(row["listed_url_evidence_ref"]),))])
    price = row["text"].split("\n")[-1]
    item = {"outcome": "shop", "title": {"evidence_ref": heading}, "fields": [
        {"id": "price", "statement": price, "publication_status": "supported", "source_form": "prose",
         "evidence": {"evidence_ref": row["record_evidence_ref"], "quote": price}}]}
    plan = {"allow_alternative_items": True, "minimum": 1, "fields": [{"id": "price", "label": "Price", "kind": "fact"}]}
    results = _project_itemized_research([item], {"shop": {"itemized": plan}},
                                         {"read-1": first, "opened": opening}, publication=evidence)
    if not results:
        return False, False
    field, = results[0].presentation.fields
    return bool(field.value or field.statement), price in f"{field.value} {field.statement}"


def landed(n, extra="?th=1"):
    return f"https://shop.test/item/{n}{extra}"


@pytest.mark.parametrize("label", LABELS)
@pytest.mark.parametrize("extra", ["", "?th=1", "/?th=1&ref=list", "#top"])
def test_a_row_describes_the_page_its_link_opened(label, extra):
    assert shown(1, 1, {1: [landed(1, extra)]}, label=label) == (True, True)


@pytest.mark.parametrize("label", LABELS)
def test_a_link_that_led_to_another_rows_address_proves_no_price(label):
    # Row 1's link ended at the address of row 2, which was never opened from the list.
    assert shown(1, 1, {1: [landed(2, "")]}, label=label) == (False, False)
    # An address that no row has can still be another row's product.
    assert shown(1, 1, {1: [landed(99, "")]}, label=label) == (False, False)


@pytest.mark.parametrize("own_links", ["content", "picture"])
def test_a_rows_own_picture_and_price_links_are_not_other_rows(own_links):
    assert shown(1, 1, {1: [landed(1)]}, own_links=own_links) == (True, True)
    assert shown(1, 2, {1: [landed(1)]}, own_links=own_links) == (False, False)
    assert shown(1, 1, {1: [landed(1)], 2: [landed(1)]}, own_links=own_links) == (False, False)


@pytest.mark.parametrize("options", [
    {"landings": {1: [landed(1)]}},
    # Both pages were opened, and each row still speaks for its own page only.
    {"landings": {1: [landed(1)], 2: [landed(2)]}},
    # A page headed with the other item's name is still not the page that row opened.
    {"landings": {1: [landed(1)], 2: [landed(2)]}, "same_name": True},
])
def test_another_items_row_never_gives_its_price(options):
    assert shown(1, 2, **options) == (False, False)


@pytest.mark.parametrize("options", [
    {"landings": {1: [landed(1)]}, "status": "failed"},
    {"landings": {1: [landed(1)]}, "hide_link": True},
    # One link that led to two pages does not say which one the row describes.
    {"landings": {1: [landed(1), landed(1, "?th=2")]}},
])
def test_an_unproven_opening_gives_no_price(options):
    assert shown(1, 1, **options) == (False, False)


@pytest.mark.parametrize("cited", [1, 2])
@pytest.mark.parametrize("options", [
    {"landings": {1: ["https://shop.test/family"], 2: ["https://shop.test/family"]}},
    {"landings": {1: [landed(1)], 2: [landed(1)]}},
    {"landings": {1: [landed(1)]}, "share_link": (1, 2)},
])
def test_a_page_that_two_rows_led_to_takes_no_price(options, cited):
    assert shown(1, cited, **options) == (False, False)


@settings(max_examples=60, deadline=None)
@given(picked=st.integers(0, COUNT - 1), cited=st.integers(0, COUNT - 1), others=st.sets(st.integers(0, COUNT - 1)),
       shared=st.sets(st.integers(0, COUNT - 1)), extra=st.sampled_from(["", "?th=1", "?q=a%2Bb", "/"]),
       label=st.sampled_from(LABELS))
def test_only_the_one_row_that_opened_the_page_describes_it(picked, cited, others, shared, extra, label):
    pages = {n: landed("family" if n in shared else n, extra) for n in {picked, *others}}
    alone = sum(page == pages[picked] for page in pages.values()) == 1
    expected = picked == cited and alone and picked not in shared
    assert shown(picked, cited, {n: [page] for n, page in pages.items()}, label=label) == (expected, expected)


@pytest.mark.parametrize("second, price, expected", [
    # The same entry twice, the same name at another price, and another product.
    ("樹脂 白", "¥990", True), ("樹脂 白", "¥1,200", False), ("樹脂 黒", "¥990", False)])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("links", [("/item/1", "/item/1"), ("/item/1", "/item/1?ref=ad")])
@pytest.mark.parametrize("place", [(), ("navigation_card",), ("table_row", "table_cell")])
def test_a_product_listed_twice_keeps_its_price(second, price, expected, reverse, links, place):
    page, text, entries = "https://shop.test/item/1?th=1", "", []
    for name, shown_price, url in [("樹脂 白", "¥990", links[0]), (second, price, links[1])][::-1 if reverse else 1]:
        start = len(text)
        text += f"{name}\n{shown_price}\n"
        # Real cards and table rows also carry their own place in the page.
        entries.append({"text": name, "url": "https://shop.test" + url, "listing_content_link": True,
                        **{key: str(len(entries)) for key in place},
                        "listing_spans": {"text": [start, len(text) - 1]}})
    listing = {"url": SHOP, "text": text, "links": entries, "atomic_text_capture": True}
    visits = dict.fromkeys(link["url"] for link in entries)
    read_result = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [listing, {"url": page, "document_title": "樹脂 白", "atomic_text_capture": True}],
        "pages": [{"status": "completed", "read_kind": "text", "requested_url": SHOP, "page_url": SHOP},
                  *({"status": "completed", "read_kind": "text", "requested_url": url, "page_url": page} for url in visits)]})
    evidence, native = PublicationEvidence(), {"r": read_result}
    own = 1 if reverse else 0
    name, link = (register_field_reference(read_result, f"/documents/0/links/{own}/{field}", entries[own][field], publication=evidence)
                  for field in ("text", "url"))
    evidence.admit([name, link])
    anchor, metadata = evidence.read({"evidence_ref": name}, native)
    assert evidence.linked_fact(anchor, metadata, page, native, selected=None, infer=True, page_heading=True,
                                item_page=False) == (expected, False)


SITE = "https://shop.test"


@pytest.mark.parametrize("own, other, page, expected", [
    # The page is another row's product, at an address the site changed as it opened.
    ("/item/1", "/item/2", "/item/2", False), ("/item/1", "/item/2", "/item/2?th=1", False),
    ("/item/1", "/item/2", "/item/2/", False), ("/item/1", "/item/2", "/item/2#top", False),
    ("/item/1", "/item/2?ref=list", "/item/2", False), ("/item/1", "/item/2?ref=list", "/item/2?th=1", False),
    ("/item/1", "/Item/%32", "/item/2?th=1", False), ("/item/1", "/", "/?gone=1", False), ("/item/1", "/item/2", "/spool-red", False),
    ("/item/1", "/item/2", "https://shop.example/item/2", False), ("/#/item/1", "/#/item/2", "/#/item/2", False),
    ("/item/11", "/p?id=22", "/item/22", False), ("/dp/11", "/click?url=%2Fdp%2F22", "/dp/22", False),
    ("/phone-15-pro", "/phone-15", "/en/phone-15", False), ("/spool-red-large", "/spool-red", "/spool-red-77", False),
    ("/item/2/1", "/item/2", "/en/item/2", False), ("/item/2/1", "/item/2", "/item/2", False),
    ("/white/dp/1/ref=sr_2", "/red/dp/2/ref=sr_1", "/red/dp/2?th=1", False), ("/click?url=%2Fdp%2F1", "/dp/2", "/dp/2", False),
    ("/click?url=%2Fdp%2F1", "/click?url=%2Fdp%2F2", "/dp/2?th=1", False), ("/click?url=%2Fdp%2F1", "/click?url=%2Fdp%2F2", "/click", False),
    ("/dp/1", "/click?url=%2Fdp%2F1%3Fcolor%3Dred", "/dp/1?color=red", False),
    # Only a value in the address tells the products apart.
    ("/p?id=1", "/p?id=2", "/p?id=2", False), ("/p?id=1", "/p?id=2", "/p?id=2&th=1", False),
    ("/p?id=1", "/p?id=2", "/p?item=2", False), ("/p?id=1", "/p?id=2", "/p", False), ("/p?id=1", "/item/2", "/p?id=2", False),
    ("/p?id=1&ref=a", "/p?id=2&ref=a", "/p?id=2", False), ("/p?id=1", "/p?id=2", "/p?id=1&id=2", False),
    ("/p", "/p?id=2", "/p?id=2&th=1", False), ("/p", "/p?id=2", "/p?id=3", False),
    ("/p?id=1&pos=2", "/p?id=2&pos=1", "/p?pos=2", False),
    # The link or the page carries another row's product as a value.
    ("/click?url=/item/1&next=/item/2", "/item/3", "/item/2", False), ("/item/1?from=/item/2", "/item/2?from=/item/1", "/item/2", False),
    ("/p?id=1", "/item/2", "/p?item=2", False), ("/click?url=/item/1", "/item/2", "/click?item=2", False),
    ("/p?11", "/item/22", "/p?22", False), ("/shop#item=1", "/item/2", "/shop#item=2", False),
    # Two different rows for one address, and addresses that cannot be read.
    ("/item/1", "http://[bad/a", "/item/2", False),
    ("/item/1", "/item/1/", "/item/1?th=1", False), ("/item/1?ref=list", "/item/1", "/item/1?th=1", False),
    ("/item/1", "/item/2", "https://[shop.test/item/1", False),
    # The page kept this row's own address, whatever numbers and names the other rows use.
    ("/item/1", "/item/2", "/item/1", True), ("/item/1", "/item/2", "/item/1?th=1", True), ("/item/1", "/item/2", "/item/1/", True),
    ("/item/1", "/item/2", "/item/1#top", True), ("/item/1?ref=list", "/item/2?ref=list", "/item/1", True),
    ("/spool-3-pack/dp/9/ref=sr_1", "/spool-red/dp/8/ref=sr_3", "/spool-3-pack/dp/9/ref=sr_1", True),
    ("/spool-3-pack/dp/9/ref=sr_1", "/spool-red/dp/8/ref=sr_3", "/spool-3-pack/dp/9/ref=sr_1?th=1", True),
    ("/item/1", "/item", "/item/1?th=1", True), ("/item/1", "/", "/item/1?th=1", True), ("/item/1", "/item/1#white", "/item/1", True),
    ("/p?id=1", "/p?id=2", "/p?id=1", True), ("/p?id=1", "/p?id=2", "/p?id=1&th=1", True),
    ("/p?id=1&ref=a", "/p?id=2&ref=a", "/p?id=1", True), ("/#/item/1", "/#/item/2", "/#/item/1", True),
    ("/item/1", "https://other.test/item/1", "/item/1?th=1", True), ("/%E7%99%BD/1", "/x/2", "/白/1?th=1", True),
    ("/item/1", "http://[bad/a", "/item/1?th=1", True), ("/dp/B1", "/dp/B2?th=1", "/dp/B1?th=1", True),
    ("/item/1?ref=list&psc=1", "/item/2", "/item/1?ref=list&th=1", True),
    # The site encoded the search words once more, or opened the address inside a sponsored link.
    ("/dp/1?q=red+spool+1.75", "/dp/2?q=red+spool+1.75", "/dp/1?q=red%2Bspool%2B1.75&th=1", True),
    ("/click?id=7&url=%2Fdp%2F1%2F%3Fq%3Dred%2Bspool", "/click?id=8&url=%2Fdp%2F2%2F%3Fq%3Dred%2Bspool", "/dp/1?q=red%2Bspool&th=1", True),
    ("/click?url=https%3A%2F%2Fshop.test%2Fdp%2F1", "/dp/2", "/dp/1", True),
    # The address says nothing about the record any more, so the price stays out.
    ("/item/1", "/item/2", "/white-spool", False), ("/item/1", "/item/2", "/item/1/white", False),
])
@pytest.mark.parametrize("heading", [True, False])
@pytest.mark.parametrize("reverse", [False, True])
def test_a_price_is_shown_only_when_the_page_kept_its_rows_address(own, other, page, expected, heading, reverse):
    # The other row's link was never opened. Only its address tells whose page this is.
    own, other, page = (url if url.startswith("https:") else SITE + url for url in (own, other, page))
    entries = [{"text": name, "url": url, "listing_content_link": True, **({"heading_link": True} if heading else {})}
               for name, url in (("樹脂 白", own), ("樹脂 黒", other))][::-1 if reverse else 1]
    listing = {"url": SHOP, "text": "", "links": entries, "atomic_text_capture": True}
    opened = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [listing, {"url": page, "document_title": "樹脂", "atomic_text_capture": True}],
        "pages": [{"status": "completed", "read_kind": "text", "requested_url": SHOP, "page_url": SHOP},
                  {"status": "completed", "read_kind": "text", "requested_url": own, "page_url": page}]})
    evidence, native, row = PublicationEvidence(), {"r": opened}, int(reverse)
    name, link = (register_field_reference(opened, f"/documents/0/links/{row}/{field}", entries[row][field], publication=evidence)
                  for field in ("text", "url"))
    evidence.admit([name, link])
    anchor, metadata = evidence.read({"evidence_ref": name}, native)
    assert evidence.linked_fact(anchor, metadata, page, native, selected=None, infer=True, page_heading=True,
                                item_page=False) == (expected, False)


FORMS = ["/item/{0}", "/p?id={0}", "/{1}-{0}.html", "/{1}/dp/{0}/ref=sr_{2}", "/item/{0}?pos={2}", "/#/item/{0}", "/v2/{1}?sku={0}&pos={2}"]


@settings(max_examples=300, deadline=None)
@given(st.permutations(range(1, 9)), st.permutations(["white-spool", "red-spool", "3-pack", "樹脂-白"]), st.sampled_from(FORMS),
       st.sampled_from(["{0}", "{0}&th=1", "/item/{1}?th=1", "/{2}/dp/{1}", "/p?id={1}&ref=2", "/{2}-{1}", "/view/{1}/#top", "/x?item={1}"]))
def test_only_the_row_a_page_belongs_to_can_give_its_price(numbers, names, form, changed):
    from nullion.research_evidence_nodes import _kept_address

    # The list position can equal any product's number.
    rows = [SITE + form.format(numbers[n], names[n], numbers[n + 2]) for n in range(4)]
    whole = changed.startswith("{0}")

    def opened(n):
        page = changed.format(rows[n], numbers[n], names[n])
        return (page if "?" in page or not changed.endswith("th=1") else page.replace("&", "?")) if whole else SITE + page

    assert not any(_kept_address(rows[n], opened(0), rows[:n] + rows[n + 1:]) for n in range(1, 4))
    if whole and "#" not in form:
        assert _kept_address(rows[0], opened(0), rows[1:])
