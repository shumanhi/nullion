"""Real stage acceptance for publication after an unrelated native browser read."""

import os

import pytest

from tests.e2e.test_live_stage_web_matrix import (
    _submit_with_durable_tool_turn,
    catalogue,
    live_web as stage_web_session,
)

# Pytest resolves the shared fixture by this module-level name.
live_web = stage_web_session


pytestmark = pytest.mark.skipif(
    os.environ.get("NULLION_LIVE_STAGE_E2E") != "1",
    reason="Requires stage and a live browser",
)


def test_live_vegan_shortlist_preserves_supported_candidates(live_web, record_property):
    first, prior, _ = _submit_with_durable_tool_turn(
        live_web,
        "Read https://en.wikipedia.org/wiki/Ada_Lovelace in the browser and give me the page heading and URL.",
        timeout=100,
    )

    _, _, _, database, conversation, _ = live_web
    prior_reviews = len(catalogue._conversation_event_payloads(
        database, conversation, event_type="conversation.research_items_verified",
    ))
    answer, turn, elapsed = _submit_with_durable_tool_turn(
        live_web, "Find me some new restauratns around, vegan only", timeout=170,
    )
    assert turn.get("parent_turn_id") is None, turn.get("parent_turn_id")
    assert all(not row["invocation_id"].startswith("continuation:") for row in turn["tool_results"])
    assert any(row["tool_name"] == "browser_read_pages" and row["status"] == "completed"
               for row in turn["tool_results"])
    events = catalogue._conversation_event_payloads(
        database, conversation, event_type="conversation.research_items_verified",
    )[prior_reviews:]
    # A single name, unsupported leads or the previous request cannot pass.
    assert events and events[-1].get("rendered_items", 0) >= 2, (answer["text"], events)
    assert events[-1].get("complete_items", 0) >= 2, (answer["text"], events)
    assert "https://" in answer["text"]
    record_property("shortlist_latency_ms", elapsed)
    assert prior["response_fulfilled"] and "Ada Lovelace" in first["text"], first["text"]
    assert "https://en.wikipedia.org/wiki/Ada_Lovelace" in first["text"], first["text"]
    assert any(row["status"] == "completed" and row["tool_name"].startswith("browser_")
               for row in prior["tool_results"]), prior


@pytest.mark.parametrize("prompt,count,required_links,requires_filter", [
    ('Find three good places to buy fresh bagels near West 86th Street and Broadway in Manhattan. Give the shop name, street address, a reason to go, and a direct shop link if available.',
                 3, False, False),
    ('マンハッタンで日本語の本を買える書店を2軒探してください。店舗名、住所、各店舗の公式ページを教えてください。',
                 2, True, False),
    ('Compare two currently sold US ink-tank home printers with automatic duplex printing. Name both models, flag one drawback each, and include direct manufacturer links.',
                 2, True, True),
], ids=['bagel-with-address', 'japanese-bookshops', 'duplex-ink-tank'])
def test_live_recommendation_requirements(live_web, record_property, prompt, count, required_links, requires_filter):
    answer, turn, elapsed = _submit_with_durable_tool_turn(live_web, prompt, timeout=420)
    record_property("recommendation_latency_ms", elapsed)
    _, _, _, database, conversation, _ = live_web
    events = catalogue._conversation_event_payloads(
        database, conversation, event_type="conversation.research_items_verified",
    )
    _assert_recommendation_result(answer["text"], turn, events, count, required_links, requires_filter)


def _assert_recommendation_result(text, turn, events, count, required_links, requires_filter):
    from markdown_it import MarkdownIt

    plans = [outcome["itemized"] for tool in turn["tool_results"] if tool["tool_name"] == "request_tool_scope"
             for outcome in tool["output"].get("request_outcomes", {}).get("outcomes", ())
             if outcome.get("itemized")]
    assert plans and plans[-1]["minimum"] == count, text
    fields = plans[-1]["fields"]
    links = [field for field in fields if field["kind"] == "source_link"]
    assert links and any(field["required"] for field in links) == required_links, fields
    if requires_filter:
        assert any(field.get("qualifies_item") and field["kind"] == "fact" for field in fields), fields
    assert turn["response_fulfilled"] and events, text
    assert events[-1]["complete_items"] >= count and events[-1]["rendered_items"] == count, text
    # Check what the reader sees. A shop address previously became 1,872
    # characters of menu and footer, while all receipt counts were green.
    tokens = MarkdownIt().parse(text)
    for block in tokens:
        if block.type == "inline":
            visible = "".join("\n" if child.type in {"softbreak", "hardbreak"} else child.content
                              for child in block.children or () if child.type not in {"link_open", "link_close"})
            assert all(len(line) <= 700 for line in visible.splitlines()), visible
    urls = {child.attrGet("href") for token in tokens for child in token.children or ()
            if child.type == "link_open"}
    if required_links:
        assert len(urls) >= count, text


def test_live_browser_only_nearby_shops_open_the_destinations(live_web, record_property):
    """Exercise browser-only lookup on Stage without changing the configured provider."""
    from markdown_it import MarkdownIt

    response, turn, elapsed = _submit_with_durable_tool_turn(
        live_web,
        "Use only the browser, no search API. Find three good places to buy fresh bagels near West 86th "
        "Street and Broadway in Manhattan. For each give the shop name, street address, a reason to go, "
        "and a direct link to the shop's own website.",
        timeout=300,
    )
    rows = turn['tool_results']
    tools = [r['tool_name'] for r in rows]
    record_property('browser_only_ms', elapsed)
    assert 'web_search' not in tools, tools
    assert any(r['status'] == 'completed' and r['tool_name'].startswith('browser_') for r in rows), tools
    events = catalogue._conversation_event_payloads(
        live_web[3], live_web[4], event_type='conversation.research_items_verified')
    _assert_recommendation_result(response['text'], turn, events, 3, True, False)
    destinations = {doc['url'] for row in rows if row['status'] == 'completed'
                    and row['tool_name'].startswith('browser_')
                    for doc in row['output'].get('documents', ()) if doc.get('url')
                    and not doc.get('publisher_collection') and not doc.get('publisher_article')}
    links = {node.attrGet('href') for block in MarkdownIt().parse(response['text'])
             for node in block.children or () if node.type == 'link_open'}
    assert len(links & destinations) >= 3, (response['text'], destinations)


def test_live_hp_comparison_keeps_duplex_and_links_for_both_products(live_web, record_property):
    """Replay the production comparison where the second model lost a documented specification."""
    from urllib.parse import urlsplit

    from markdown_it import MarkdownIt

    answer, turn, elapsed = _submit_with_durable_tool_turn(
        live_web,
        "Use the HP US store listing https://www.hp.com/us-en/shop/vwa/printers/feat=Two-sided-printing&prntbrnd=Smart-Tank "
        "to compare the two Smart Tank printers listed. Give the model, sale price if shown, duplex capability "
        "and direct HP product link for each.",
        timeout=300,
    )
    record_property("comparison_latency_ms", elapsed)
    events = catalogue._conversation_event_payloads(
        live_web[3], live_web[4], event_type="conversation.research_items_verified",
    )
    reply = answer["text"]
    assert turn.get("response_fulfilled") and events, reply
    assert events[-1]["complete_items"] == events[-1]["rendered_items"] == 2, reply
    urls = {urlsplit(token.attrGet("href")) for block in MarkdownIt().parse(reply)
            for token in block.children or () if token.type == "link_open"}
    products = {url.path for url in urls if url.hostname in {"www.hp.com", "hp.com"}
                and url.path.startswith("/us-en/shop/pdp/")}
    assert len(products) == 2, reply
    assert all(any(model in path for path in products) for model in ("7001", "7303")), reply
    assert "7001" in reply and "7303" in reply, reply
    assert reply.count("$") >= 2 and "automatic" in reply.casefold(), reply
    # Check the price of each actual product, not a coupon or two copies
    # of the same manufacturer's list price.
    import re

    listing = [item for receipt in turn["tool_results"] if receipt["tool_name"] == "browser_read_pages"
               for item in receipt["output"].get("items", [])]
    for model in ("7001", "7303"):
        matches = [row for row in listing if model in row.get("title", "")]
        if matches:
            prices = re.findall(r"\$[\d,]+\.\d{2}", matches[0].get("compact_text", ""))
            assert prices and prices[-1] in reply, (model, prices, reply)

    assert any(result["tool_name"] == "browser_read_pages" and result["status"] == "completed"
               for result in turn["tool_results"]), reply
