"""A page that a plan only guessed never ends the research. Nothing leaves the container."""
from dataclasses import dataclass
import json
from datetime import UTC, datetime
from urllib.parse import parse_qs, urlsplit

import pytest

from tests.e2e.test_plain_question_search_plan import _page
from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

GUESS, FOUND = "https://museum.test/guessed", "https://guide.test/museum"
GOAL, FACT = "Sonntag Öffnungszeit des Museums", "Sonntags ist das Museum von 10:30 bis 17:30 Uhr geöffnet."
ENGINES = ("https://one.test/find?q=", "https://two.test/find?q=")


@dataclass
class Case:
    live: tuple = ()
    plan: tuple = ()
    asked: str = "美術館は日曜日に何時に開きますか？"
    goal: str = GOAL
    profile: tuple = ()


def ask(tmp_path, monkeypatch, case):
    """The pages of each read, the tools of each model call and the reply."""
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import browser_config
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    profile = tmp_path / "profile.json"
    profile.write_text(json.dumps(dict(case.profile)))
    monkeypatch.setattr("nullion.preferences._PROFILE_PATH", profile)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", " ".join(engine + "{searchTerms}" for engine in ENGINES))
    monkeypatch.setattr(browser_config, "_refused_until", {})
    monkeypatch.setattr(browser_config, "_refusal_waits", {})
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    reads, calls = [], []

    def document(url):
        if not url.startswith(ENGINES):
            return {"url": url, "document_title": "Museum", "atomic_text_capture": True, "links": [], "text": FACT}
        name = "Museum Öffnungszeit"
        return {"url": url, "document_title": f"{parse_qs(urlsplit(url).query)['q'][0]} - 検索", "text": name,
                "atomic_text_capture": True, "publisher_collection": True, "links": [
                    {"text": name, "url": FOUND, "listing_content_link": True, "text_char_start": 0,
                     "text_char_end": len(name)}]}

    def read(invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        reads.append(urls)
        opened = [url for url in urls if url.startswith(case.live)] if case.live else []
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed" if opened else "failed", {
            "result_kind": "browser_page_collection", "completed_pages": len(opened),
            "documents": [document(url) for url in opened], **({} if opened else {"failure_reason": "source_error"}),
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url, "requested_url": url} if url in opened
                      else {"status": "failed", "read_kind": "text", "requested_url": url, "failure_reason": "source_error",
                            "failure_scope": "source", "status_code": 404, "error": "HTTP Error 404"} for url in urls]})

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
                return text("Keine Seite war lesbar.")
            calls.append([tool["name"] for tool in options["tools"]])
            if len(calls) == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"], "initial_public_pages": [GUESS], **dict(case.plan),
                    "required_outcomes": [{"id": "h", "kind": "fact", "description": case.goal}]})
            if page := _page(options, FACT):
                return call("present_research_answer", {"answer": f"{FACT} [{page}]", "outcomes": [
                    {"id": "h", "complete": True, "evidence": [{"page": page, "quote": FACT}]}]})
            return text("Keine Seite war lesbar.")

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": "web:dead", "text": case.asked})
    assert response.status_code == 200
    return reads, calls, response.json()["text"]


def searches(reads):
    return [parse_qs(urlsplit(url).query)["q"][0] for batch in reads for url in batch if url.startswith(ENGINES)]


def test_a_guessed_page_that_does_not_exist_leads_to_a_search(tmp_path, monkeypatch):
    reads, calls, reply = ask(tmp_path, monkeypatch, Case(live=(*ENGINES, FOUND)))
    assert reads[0] == [GUESS] and searches(reads) == [GOAL] and reads[-1] == [FOUND], reads
    # One call plans and one call answers. The search itself asks no model.
    assert len(calls) == 2 and FACT in reply, (calls, reply)


def test_a_planned_result_page_that_fails_is_followed_by_the_next_engine(tmp_path, monkeypatch):
    planned = ENGINES[0] + "Museum"
    reads, _, reply = ask(tmp_path, monkeypatch, Case(live=(ENGINES[1], FOUND), plan=(("initial_public_pages", [planned]),)))
    assert reads[0] == [planned] and reads[1][0].startswith(ENGINES[1]) and len(reads) == 3 and FACT in reply, reads


def test_a_search_that_finds_nothing_either_ends_soon_with_an_answer(tmp_path, monkeypatch):
    reads, calls, reply = ask(tmp_path, monkeypatch, Case())
    assert searches(reads) == [GOAL] * len(ENGINES) and len(reads) == 3 and len(calls) <= 3, (reads, calls)
    assert reply.strip()


@pytest.mark.parametrize("case", [
    Case(live=(GUESS, *ENGINES, FOUND)),
    Case(live=(*ENGINES, FOUND), asked=f"{GUESS} は何時に開きますか？"),
    Case(live=(*ENGINES, FOUND), goal="Antwort an ada@example.com"),
    Case(live=(*ENGINES, FOUND), goal="Museum bei 77 Fixture Lane", profile=(("address", "77 Fixture Lane"),)),
    Case(live=(*ENGINES, FOUND), goal="Rückruf an (212) 555-0100", profile=(("phone", "+1 212 555 0100"),))],
    ids=["readable", "named by the person", "contact details", "saved address", "saved phone"])
def test_nothing_else_starts_a_search(tmp_path, monkeypatch, case):
    reads, _, reply = ask(tmp_path, monkeypatch, case)
    assert not searches(reads) and reply.strip(), reads
