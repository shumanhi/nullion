"""A list whose start pages leave a detail open: the linked pages are read together and the list is written once, in the web chat."""
from datetime import UTC, datetime
import os

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

NAMES = [f"Museum {word}" for word in ("Ahorn", "Birke", "Buche", "Eiche", "Erle", "Esche", "Fichte", "Kiefer", "Lärche", "Linde", "Pappel", "Ulme")]
CLOSED = "Museum Weide"


def _site(name):
    return f"https://{name.split()[1].lower().replace('ä', 'ae')}.test/"


@pytest.mark.parametrize("ending", ["asks", "stubborn", "nothing_to_open"])
def test_a_named_list_is_written_once_with_the_linked_pages(tmp_path, monkeypatch, ending):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate
    from tests.workflow_provider_protocol import quoted_item, workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    texts = {_site(name): f"{name}\nBaumweg {number + 30}" for number, name in enumerate(NAMES)}
    if ending != "nothing_to_open":
        texts |= {_site(name) + "preise": f"{name}\nEintritt {number + 10},50 €" for number, name in enumerate(NAMES)}
    reads, forms = [], []

    def read(invocation):
        asked = [page["url"] for page in invocation.arguments["pages"]]
        reads.append(asked)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "status": "completed", "result_kind": "browser_page_collection",
            "pages": [{"status": "completed", "requested_url": url, "page_url": url, "read_kind": "text"} if url in texts else
                      {"status": "failed", "requested_url": url, "read_kind": "text", "failure_reason": "source_error"} for url in asked],
            "documents": [{"url": url, "text": texts[url], "observed_title": texts[url].split("\n")[0],
                           "links": [] if url.endswith("preise") else [{"text": "Preise", "url": url + "preise"}]} for url in asked if url in texts]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                               capability_tags=("web",), independent_batch=("pages", "independent_pages"),
                               input_schema=page_read_batch_schema()), read)

    class Model:
        def create(self, **options):
            tools = {tool["name"]: tool["input_schema"]["properties"] for tool in options.get("tools") or ()}
            if (form := tools.get("present_research_answer")) is not None:
                forms.append(list(form))
                if "open_first" in form and (ending == "stubborn" or len(forms) == 1):
                    return call("present_research_answer", {"open_first": [f"P{number}-1" for number in range(1, len(NAMES) + 1)], "items": []})
                known = ",50 €" in str(options["messages"])
                rows = [quoted_item(options, "liste", name, ort=f"Baumweg {number + 30}", **({"preis": f"Eintritt {number + 10},50 €"} if known else {}))
                        for number, name in enumerate(NAMES)]
                return call("present_research_answer", {"open_first": [], "items": [*rows, {"outcome": "liste", "name": CLOSED}]})
            if (reply := workflow_provider_reply(options, completion=True)) is not None:
                return reply
            return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                "required_tool_names": ["browser_read_pages"], "evidence_policy": "fresh",
                "initial_public_pages": [*map(_site, [*NAMES, CLOSED])],
                "required_outcomes": [{"id": "liste", "kind": "fact", "description": "Eintritt je Haus", "itemized": {
                    "fields": [{"id": "preis", "label": "Eintritt"}]}}]})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        reply = client.post("/api/chat", json={"text": "Eintritt für " + ", ".join([*NAMES, CLOSED]), "conversation_id": "web:liste"}).json()["text"]
    linked = [url for asked in reads for url in asked if url.endswith("preise")]
    # Every linked page once, and one short step more than an answer without them.
    assert sorted(linked) == sorted(_site(name) + "preise" for name in NAMES) and len(forms) == 2, (forms, reads)
    assert all((f"{number + 10},50" in reply) is (ending != "nothing_to_open") for number in range(len(NAMES))), reply
    assert "open_first" in forms[0] and "open_first" not in forms[1], forms
    # The one whose page could not be opened is not left out silently.
    assert "Eintritt" in reply.partition(CLOSED)[2], reply
