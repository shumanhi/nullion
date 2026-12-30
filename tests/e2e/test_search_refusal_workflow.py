"""Chat keeps working when every search engine refuses. No request leaves the container."""
from dataclasses import dataclass
from datetime import UTC, datetime
import os

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, quoted_item, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

ENGINES = "https://one.test/find?q=", "https://two.test/find?q="
GUIDE = "https://guide.test/new"
SHOWS = {"光の庭": "会場は北館です。", "Éclats": "会場は南館です。"}


PAGE_TOOLS = "browser_open", "browser_preview_links"


# A plan can list tools the page reader already covers, or one that acts on a
# page. Neither may end at one engine.
@pytest.mark.parametrize("backup_opens, extra, home_pages", [
    (True, (), False), (False, (), False), (True, PAGE_TOOLS, False), (False, PAGE_TOOLS, False),
    (True, ("browser_click_element",), False), (True, (), True), ("lists", (), False)])
def test_refused_searches_use_the_plans_own_site_or_end_early(tmp_path, monkeypatch, backup_opens, extra, home_pages):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.agent_turn.model_step import _SEARCH_UNAVAILABLE
    from nullion.plugins.browser_plugin import browser_config
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", " ".join(f"{engine}{{searchTerms}}" for engine in ENGINES))
    monkeypatch.setattr(browser_config, "_refused_until", {})
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    body = "\n".join(f"{name}\n{place}" for name, place in SHOWS.items())
    guide = {"url": GUIDE, "document_title": "展覧会案内", "text": body, "atomic_text_capture": True, "links": []}
    if backup_opens == "lists":
        # The plan's own site names the shows. Their places are on each show's page.
        body = "\n".join(SHOWS)
        guide.update(text=body, publisher_collection=True, links=[
            {"text": name, "url": f"https://guide.test/show/{n}", "listing_content_link": True,
             "text_char_start": body.index(name), "text_char_end": body.index(name) + len(name)}
            for n, name in enumerate(SHOWS)])
    own = {f"https://guide.test/show/{n}": {"url": f"https://guide.test/show/{n}", "document_title": name,
           "observed_title": name, "text": f"{name}\n{place}", "atomic_text_capture": True, "links": []}
           for n, (name, place) in enumerate(SHOWS.items())}
    homes = [f"https://{name}.test/" for name in ("kai", "ten", "ran", "kan")]
    reads, requests = [], []

    def listed(url):
        """An engine that matched one common word lists the home pages of sites named after it."""
        names = [f"展覧会 サイト{n}" for n, _ in enumerate(homes)]
        text = "\n".join(names)
        return {"url": url, "document_title": "展覧会 会場 - 検索", "text": text, "atomic_text_capture": True,
                "publisher_collection": True, "links": [
                    {"text": name, "url": home, "listing_content_link": True, "text_char_start": text.index(name),
                     "text_char_end": text.index(name) + len(name)} for name, home in zip(names, homes)]}

    def read(invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        reads.extend(urls)
        opened = [url for url in urls if url == GUIDE and backup_opens or home_pages and url.startswith(ENGINES[0])
                  or url in own]
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed" if opened else "failed", {
            "result_kind": "browser_page_collection", "documents": [
                guide if url == GUIDE else own.get(url) or listed(url) for url in opened], "pages": [
                {"status": "completed", "read_kind": "text", "page_url": url, "requested_url": url} if url in opened else
                {"status": "failed", "read_kind": "text", "requested_url": url, "failure_reason": "source_error",
                 "status_code": 429} for url in urls]}, error=None if opened else "Refused")

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    for name in extra:
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
            capability_tags=("web",)), lambda invocation: pytest.fail(invocation.tool_name))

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
            requests.append(options)
            names = {tool["name"] for tool in options["tools"]}
            if "present_research_answer" not in names:
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": [*extra, "browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_search": [{"outcome": "shows", "query": "展覧会 会場", "fields": ["place"]}],
                    "backup_public_pages": [GUIDE],
                    "required_outcomes": [{"id": "shows", "kind": "fact", "description": "展覧会と会場", "itemized": {
                        "allow_alternative_items": True, "minimum": 2,
                        "fields": [{"id": "place", "label": "会場"}]}}]})
            return call("present_research_answer", {"items": [
                quoted_item(options, "shows", name, place=place) for name, place in SHOWS.items()]})

    replies = []
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        for turn in range(2):
            response = client.post("/api/chat", json={"conversation_id": f"web:refused-{backup_opens}-{len(extra)}-{turn}",
                                                      "text": "展覧会を二つと会場を教えてください。"})
            assert response.status_code == 200
            replies.append((response.json()["text"], tuple(reads), len(requests)))
            reads.clear()
            requests.clear()
    (first, first_reads, first_calls), (second, second_reads, second_calls) = replies
    # No engine answered: with a known site read, each answer says so. Without one, the tip about a key comes once.
    from nullion.tips import SEARCH_REFUSED_TIP
    known_site_only = bool(backup_opens) and not home_pages
    assert [reply.count(SEARCH_REFUSED_TIP) for reply in (first, second)] == [
        int(not home_pages and not known_site_only), 0], replies
    assert ["The search engines need a short break" in reply for reply in (first, second)] == [known_site_only] * 2, replies
    # The first engine is asked, then the next one together with the site the plan named.
    assert first_reads[0].startswith(ENGINES[0]) and first_reads.count(GUIDE) == 1
    assert sum(url.startswith(ENGINES[1]) for url in first_reads) == 1, first_reads
    if home_pages:
        # Useless results are kept and opened too, but they no longer end the search.
        assert set(homes) & set(first_reads) and all(show in first for show in ("光の庭", "Éclats")), replies
        return
    if backup_opens == "lists":
        assert set(own) <= set(first_reads) and set(own) <= set(second_reads), replies
        assert all(part in reply for reply in (first, second) for show in SHOWS.items() for part in show), replies
        return
    assert len(first_reads) == 3 and set(first_reads[1:]) > {GUIDE}
    if backup_opens:
        assert all(part in reply for reply in (first, second) for show in SHOWS.items() for part in show), replies
        # The planned searches run by themselves, whatever other tools the plan picks.
        assert first_calls == second_calls == 2
        # The next question does not ask the refusing engines again.
        assert second_reads == (GUIDE,)
    else:
        # The planning call is the only one. Nothing was read, so no answer is written.
        assert first.startswith(_SEARCH_UNAVAILABLE) and first_calls == 1, replies
        assert second.startswith(_SEARCH_UNAVAILABLE) and second_calls == 1, replies
        # What was looked for is named, because a detail from memory shows only there.
        assert all("I was looking for: 展覧会 会場" in reply for reply in (first, second)), replies


def test_a_secret_in_a_planned_search_is_not_shown():
    from types import SimpleNamespace
    from nullion.agent_turn.model_step import _search_unavailable_reply

    plan = SimpleNamespace(response_requirements={"_planned_reads": {"search": ["会場 https://a.test/?token=abc123def456ghi789"]}})
    reply = _search_unavailable_reply([plan])
    assert "会場" in reply and "abc123def456ghi789" not in reply
