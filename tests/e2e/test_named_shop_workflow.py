"""A question that names a shop, through the real chat route. No request leaves the container."""
from dataclasses import dataclass
from datetime import UTC, datetime
import os

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, shown_pages, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

ENGINES = "https://one.test/find?q=", "https://two.test/find?q="
SHOP = "https://shop.test/find?product=lampe"
ITEMS = {"Lampe Aurore": "38,50 €", "北の灯り": "7,480円", "Lampe Brume": "41,20 €", "Lampe Cèdre": "52,90 €",
         "Lampe Dune": "33,10 €", "Lampe Écume": "47,60 €", "Lampe Forêt": "29,90 €", "Lampe Givre": "61,30 €"}
TABLE = "\n".join("\t".join((f"Row {n}", *(f"{n}{k},00 € for another lamp" for k in range(7)))) for n in range(1, 40))


def _address(name):
    return "https://shop.test/items/" + "/".join(["section"] * 200) + f"/{list(ITEMS).index(name)}"


def _item_page(name):
    """The price stands at the top, below the options. A comparison table and long notes follow."""
    notes = "\n".join(f"Note {n}. This sentence describes the price, materials and care at length." for n in range(40))
    body = "\n".join((name, *(f"Option {n}" for n in range(1, 25)), ITEMS[name], notes))
    return {"url": _address(name), "observed_title": name, "document_title": name, "observed_text": body[:2000], "text": body,
            "text_length": len(body), "truncated": False, "atomic_text_capture": True, "table_text": TABLE,
            "table_headers": [], "links": []}


def _list_page(url, title):
    links = [{"text": name, "url": _address(name), "listing_candidate": True, "listing_content_link": True} for name in ITEMS]
    menu = [{"text": f"Rayon {n}", "url": f"https://shop.test/menu/{n}"} for n in range(20)]
    body = "\n".join((title, *ITEMS, *(row["text"] for row in menu)))
    return {"url": url, "document_title": title, "publisher_collection": True, "text": body, "text_length": len(body),
            "truncated": False, "atomic_text_capture": True, "links": [*links, *menu]}


def _ask(tmp_path, monkeypatch, conversation, pages, search_page=None, *, by_row=False):
    """Ask for eight lamps with prices. ``pages`` are the addresses that open.

    The reply quotes each price alone. With ``by_row`` it quotes the lamp's name together with its price,
    and with "gap" it leaves out the words between them.
    """
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import browser_config
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", " ".join(f"{engine}{{searchTerms}}" for engine in ENGINES))
    monkeypatch.setattr(browser_config, "_refused_until", {})
    monkeypatch.setattr(browser_config, "_refusal_waits", {})
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    reads, answers = [], []

    def read(invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        reads.append(urls)
        shown = {**pages, **{url: search_page(url) for url in urls if search_page and url.startswith(ENGINES[0])}}
        documents = [shown[url] for url in urls if url in shown]
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed" if documents else "failed", {
            "result_kind": "browser_page_collection", "documents": documents, "pages": [
                {"status": "completed", "read_kind": "text", "page_url": url, "requested_url": url} if url in shown else
                {"status": "failed", "read_kind": "text", "requested_url": url, "failure_reason": "source_error",
                 "status_code": 429 if url.startswith(ENGINES) else 403} for url in urls]}, error=None if documents else "Refused")

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)

    @dataclass
    class Model:
        model: str = "saved"
        reasoning_effort: str = "medium"

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            if not options.get("tools"):
                return text("[]")
            tools = {tool["name"]: tool for tool in options["tools"]}
            if "present_research_answer" not in tools:
                assert "named_site_search_pages" in str(tools["request_tool_scope"])
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_search": [{"outcome": "lamps", "query": "lampe shop.test", "fields": ["price"]}],
                    "named_site_search_pages": [SHOP],
                    "required_outcomes": [{"id": "lamps", "kind": "fact", "description": "Lampes et prix", "itemized": {
                        "allow_alternative_items": True, "minimum": len(ITEMS), "fields": [{"id": "price", "label": "Prix"}]}}]})
            answers.append(options)
            shown = shown_pages(options)

            def priced(name, price):
                # Cite only what this request shows, as a model has to: the item's own page, or its place in a list.
                for page in sorted(shown, key=lambda key: f"url: {_address(name)}\n" not in shown[key]):
                    at = shown[page].find(f"\n{name}\n")
                    if at >= 0 and price in (rest := shown[page][at + 1:]):
                        row = rest[:rest.index(price) + len(price)]
                        quote = row if by_row is True else f"{name} ... {price}" if by_row == "gap" else price
                        return {"outcome": "lamps", "name": name, "links": [{"link": page}],
                                "facts": [{"field": "price", "text": price, "page": page, "quote": quote}]}
                return {"outcome": "lamps", "name": name}

            items = [priced(*item) for item in ITEMS.items()]
            return call("present_research_answer", {"items": items})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": f"web:{conversation}",
                                                  "text": "Huit lampes de la boutique Lumière avec leur prix ?"})
    assert response.status_code == 200
    assert len(answers) == 1
    return response.json()["text"], reads


@pytest.mark.parametrize("shop_opens, engines_answer", [(True, True), (True, False), (False, True)])
def test_a_named_shop_is_searched_first_and_its_own_prices_reach_the_answer(tmp_path, monkeypatch, shop_opens, engines_answer):
    pages = {_address(name): _item_page(name) for name in ITEMS}
    if shop_opens:
        pages[SHOP] = _list_page(SHOP, "Lampes")
    reply, reads = _ask(tmp_path, monkeypatch, f"shop-{shop_opens}-{engines_answer}", pages,
                        (lambda url: _list_page(url, "lampe shop.test - Search")) if engines_answer else None)
    assert reads[0][0] == SHOP and reads[0][1].startswith(ENGINES[0]) and len(reads[0]) == 2
    opened = [url for urls in reads for url in urls]
    assert len(opened) == len(set(opened)), reads
    # The shop's own list and the search are two sources. Either one is enough,
    # and a refused search still moves to the next engine.
    assert [url.startswith(ENGINES[1]) for url in opened].count(True) == (not engines_answer), reads
    assert all(part in reply for item in ITEMS.items() for part in item), (reply, reads)
    assert "for another lamp" not in reply


@pytest.mark.parametrize("by_row", [False, True, "gap"])
def test_prices_on_a_shops_own_list_reach_the_answer_when_item_pages_refuse(tmp_path, monkeypatch, by_row):
    """Half the items have only their row in a list that is far too long to show in full."""
    links, lines = [], [f"Rayon {n} de la boutique" for n in range(600)]
    for name, price in ITEMS.items():
        lines += [name, "4,3", price, *(f"Livraison offerte, détail {n}" for n in range(120))]
        links += [{"text": label, "url": _address(name), "listing_candidate": True, "listing_content_link": True,
                   "heading_link": label == name} for label in (name, "4,3", price)]
    body = "\n".join([*lines, *(f"Mentions {n} de la boutique" for n in range(600))])
    shop = {"url": SHOP, "document_title": "Lampes", "publisher_collection": True, "text": body, "text_length": len(body),
            "truncated": False, "atomic_text_capture": True, "links": links}
    reply, _ = _ask(tmp_path, monkeypatch, f"shop-list-{by_row}", {
        SHOP: shop, **{_address(name): _item_page(name) for name in list(ITEMS)[:4]}}, by_row=by_row)
    # Each price stands between its own item's name and the next one.
    places = {name: reply.index(name) for name in ITEMS}
    for name, price in ITEMS.items():
        following = min((at for at in places.values() if at > places[name]), default=len(reply))
        assert price in reply[places[name]:following], (name, reply)


def test_a_price_behind_another_link_is_shown_with_a_mark_instead_of_dropped(tmp_path, monkeypatch):
    """Each lamp has its name on one line. The workshop, as a link, and the price stand on the next one."""
    from nullion.research_presentation import RESEARCH_LABELS

    lines, links = ["Lampes"], [{"text": "Atelier du Nord", "url": "https://shop.test/ateliers/nord"}]
    for name, price in ITEMS.items():
        lines += [name, f"Atelier du Nord 20:00 {price}", "7"]
        links.append({"text": name, "url": _address(name), "listing_candidate": True, "listing_content_link": True, "heading_link": True})
    body = "\n".join(lines)
    shop = {"url": SHOP, "document_title": "Lampes", "publisher_collection": True, "text": body, "text_length": len(body),
            "truncated": False, "atomic_text_capture": True, "links": links}
    reply, _ = _ask(tmp_path, monkeypatch, "shop-workshop-link", {SHOP: shop})
    places = {name: reply.index(name) for name in ITEMS}
    for name, price in ITEMS.items():
        following = min((at for at in places.values() if at > places[name]), default=len(reply))
        assert f"{price} ({RESEARCH_LABELS['unsure']})" in reply[places[name]:following], (name, reply)


def test_the_page_that_answers_keeps_its_room_beside_many_unrelated_ones(tmp_path, monkeypatch):
    """A guide names all lamps with their price. The other pages found have very long addresses."""
    guide, pages = "https://revue.test/guide", {}
    lines, links = [], []
    for name, price in ITEMS.items():
        lines += [name, price, "Une lampe que nous avons essayée."]
        links.append({"text": name, "url": f"{guide}/{len(links)}", "listing_candidate": True, "listing_content_link": True,
                      "heading_link": True})
    pages[guide] = _long_page(guide, "Lampe shop.test : le guide", lines, links)
    for n in range(24):
        url = f"https://site{n}.test/prix?from=" + "x" * 2500
        pages[url] = _long_page(url, f"Journal {n}", [f"Les lampes et le prix, article {day}" for day in range(16)], [])
    order = [guide, *(url for url in pages if "?from=" in url)]

    def search_page(url):
        found = [{"text": pages[address]["document_title"], "url": address, "listing_candidate": True,
                  "listing_content_link": True} for address in order]
        body = "\n".join(("lampe shop.test - Search", *(link["text"] for link in found)))
        return {"url": url, "document_title": "lampe shop.test - Search", "publisher_collection": True, "text": body,
                "text_length": len(body), "truncated": False, "atomic_text_capture": True, "links": found}

    reply, reads = _ask(tmp_path, monkeypatch, "crowded", pages, search_page)
    assert guide in reads[1] and len(reads[1]) > 8
    for name, price in ITEMS.items():
        assert name in reply and price in reply, reply


def _long_page(url, title, lines, links):
    body = "\n".join([title, *lines, *(f"{title}. Phrase {n}, qui continue encore un peu." for n in range(200))])
    return {"url": url, "document_title": title, "text": body, "text_length": len(body), "truncated": False,
            "atomic_text_capture": True, "links": links}
