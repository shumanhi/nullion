"""Chat answers keep each detail with its own item. No request leaves the container."""
from dataclasses import dataclass
from datetime import UTC, datetime
import os

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, quoted_item, shown_pages, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

PAGE = "https://guide.test/new"


def ask(tmp_path, monkeypatch, document, fields, answer, opened=()):
    """Send one Web chat message. ``answer`` builds the saved model's items from what it was shown.

    ``opened`` holds (link, page) pairs that the same read also opened.
    """
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    document = {"url": PAGE, "document_title": "案内 2026", "atomic_text_capture": True, "links": [], **document}
    page = document["url"]

    def read(invocation):
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": [document, *(page for _, page in opened)],
            "pages": [{"status": "completed", "read_kind": "text", "page_url": page["url"], "requested_url": link}
                      for link, page in ((page, document), *opened)]})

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
            if "present_research_answer" not in {tool["name"] for tool in options["tools"]}:
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_pages": [page],
                    "required_outcomes": [{"id": "picks", "kind": "fact", "description": "候補", "itemized": {
                        "allow_alternative_items": True, "minimum": 2, "fields": fields}}]})
            return call("present_research_answer", {"items": answer(options)})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": "web:item-details", "text": "二つ選んでください。"})
    assert response.status_code == 200
    return response.json()["text"]


@pytest.mark.parametrize("swapped", [False, True])
def test_a_detail_cited_under_another_book_is_not_shown(tmp_path, monkeypatch, swapped):
    books = {"光の庭": ("山田", "北館で本が消える。"), "Éclats": ("Dupont", "Une ville sans ombre.")}
    detail = "\n\n".join(f"{name} — {author}\n{plot}" for name, (author, plot) in books.items())
    names = list(books)

    def answer(options):
        return [quoted_item(options, "picks", name, plot=books[source][1])
                for name, source in zip(names, reversed(names) if swapped else names, strict=True)]

    reply = ask(tmp_path, monkeypatch, {"text": "1\n" + detail, "section_records": [
        {"title": "1", "detail": detail}, {"title": "2", "detail": "お知らせ"}]}, [{"id": "plot", "label": "内容"}], answer)
    assert all((plot.rstrip(".") in reply) is (not swapped) for _, plot in books.values()), reply


@pytest.mark.parametrize("swapped", [False, True])
def test_a_shop_list_price_reaches_the_product_page_it_links_to(tmp_path, monkeypatch, swapped):
    """The shop adds to a product's address as the page opens."""
    from tests.test_linked_list_records import shop

    listing = shop(8, label=("线材", "4,3", "¥129"))
    names = [link["text"] for link in listing["links"] if link.get("heading_link")]
    opened = [(f"https://shop.test/item/{n}", {
        "url": f"https://shop.test/item/{n}?th=1", "document_title": names[n], "observed_title": names[n],
        "text": f"{names[n]}\n1 kg", "atomic_text_capture": True, "links": []}) for n in (2, 5)]

    def answer(options):
        pages = {names[n]: key for n, (_, page) in zip((2, 5), opened, strict=True)
                 for key, shown in shown_pages(options).items() if f"url: {page['url']}\n" in shown}
        return [{**quoted_item(options, "picks", names[own], price=f"¥129{other if swapped else own}"),
                 "links": [{"link": pages[names[own]]}]} for own, other in ((2, 5), (5, 2))]

    reply = ask(tmp_path, monkeypatch, listing, [{"id": "price", "label": "价格"}], answer, opened)
    # A price from another product's row is never shown.
    assert all(names[n] in reply and (f"¥129{n}" in reply) is (not swapped) for n in (2, 5)), reply
