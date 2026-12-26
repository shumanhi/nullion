"""A question that names two services, shops, news sites or halls, through the real chat route. No request leaves the container."""
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import os
import re

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

FRONT, DATED = "https://casaverde.com/", "https://lumora.com/agenda"
SAVED = "Bei Empfehlungen immer Vidara Clip dazu."


def _page(url, title, lines, links, **extra):
    body = "\n".join(lines)
    return {"url": url, "document_title": title, "text": body, "text_length": len(body), "truncated": False,
            "atomic_text_capture": True, "links": links, **extra}


def _front(noun):
    """A front page of names and labels. The browser captured each card as a record."""
    names = [f"{noun} Verde {chr(65 + n)}" for n in range(16)]
    cards = [f"{name}\nNEU" if n % 8 == 5 else name for n, name in enumerate(names)]
    links = [{"url": f"{FRONT}item/{n}", "text": name, "listing_content_link": True} for n, name in enumerate(names)]
    menu = [f"Bereich {n}" for n in range(30)]
    return names, _page(FRONT, "Casa Verde", [*menu, *cards, *(f"Fußnote {n}" for n in range(300))], links,
                        section_records=[{"title": name, "detail": card, "listing_link_indices": [n]}
                                         for n, (name, card) in enumerate(zip(names, cards))])


def _agenda(noun, today):
    """A long list with a date above each name, oldest first."""
    names = [f"{noun} Lumora {chr(65 + n)}" for n in range(20)]
    days = [today - timedelta(days=3 * (len(names) - n)) for n in range(len(names))]
    lines = [f"Einleitung {n}" for n in range(200)] + ["Hier steht das ganze Programm der nächsten Wochen mit allen Terminen im Haus."]
    for name, day in zip(names, days):
        lines += [f"{day:%B} {day.day}, {day.year}", name, f"Ein Text über {name}, der noch etwas weitergeht.", "Ansehen"]
    return names, days, _page(DATED, "Lumora Agenda", lines + [f"Impressum {n}" for n in range(200)],
                              [{"url": f"https://lumora.com/item/{n}", "text": name} for n, name in enumerate(names)])


@pytest.mark.parametrize("noun,question", [
    ("Film", "Neue Filme bei Lumora oder Casa Verde?"), ("Lampe", "Neue Lampen bei Lumora oder Casa Verde?"),
    ("Meldung", "Neue Meldungen von Lumora oder Casa Verde?"), ("Konzert", "Neue Konzerte bei Lumora oder Casa Verde?")])
def test_both_named_sources_reach_the_answer_with_dates_and_clips(tmp_path, monkeypatch, noun, question):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.memory import UserMemoryEntry, UserMemoryKind
    from nullion.plugins.browser_plugin import browser_config
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.search_coverage import public_search_term
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "true")
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://search.brave.com/search?q={searchTerms}")
    monkeypatch.setattr(browser_config, "_refused_until", {})
    monkeypatch.setattr(browser_config, "_refusal_waits", {})
    now = datetime.now(UTC)
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", now))
    runtime.store.add_user_memory_entry(UserMemoryEntry("link", "workspace:workspace_admin",
        UserMemoryKind.PREFERENCE, "links", SAVED, "user", now, now))
    fresh, front = _front(noun)
    names, days, agenda = _agenda(noun, now.date() - timedelta(days=1))
    newest, labelled = names[-1], fresh[5]
    pages = {FRONT: front, DATED: agenda, **{link["url"]: _page(link["url"], link["text"], [link["text"], "Mehr dazu."], [])
                                             for page in (front, agenda) for link in page["links"]}}
    clips = {f"https://vidara.com/{n}": f"{name} | Clip | {service}"
             for n, (name, service) in enumerate([(newest, "Lumora"), (labelled, "Casa Verde")])}
    pages.update({url: _page(url, title, [title], []) for url, title in clips.items()})
    reads, answers = [], []

    def read(invocation):
        documents, rows = [], []
        reads.append([page["url"] for page in invocation.arguments["pages"]])
        for url in reads[-1]:
            page = pages.get(url)
            if "/search?" in url and (term := public_search_term(url)) and "clip" in term.casefold():
                page = _page(url, f"{term} - Search", ["Treffer"], [
                    {"url": address, "text": title, "listing_content_link": True, "listing_candidate": True}
                    for address, title in clips.items() if title.split(" | ")[0] in term],
                    publisher_collection=True, listing_candidate_capture=True)
            rows.append({"status": "completed" if page else "failed", "read_kind": "text", "page_url": url, "requested_url": url})
            documents += [page] if page else []
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed" if documents else "failed", {
            "result_kind": "browser_page_collection", "documents": documents, "pages": rows})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)

    @dataclass
    class Model:
        model: str = "named"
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
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_search": [{"outcome": "new", "query": f"{noun} neu", "fields": ["day"]}],
                    "backup_public_pages": [DATED, FRONT],
                    "required_outcomes": [{"id": "new", "kind": "fact", "description": f"{noun} neu", "itemized": {
                        "allow_alternative_items": True, "minimum": 2,
                        "named_sources": [{"quote": "Lumora", "name": "Lumora"}, {"quote": "Casa Verde", "name": "Casa Verde"}],
                        "timing": [{"id": "day", "label": "Datum", "event": "release", "mode": "rank",
                                    "order_by_date": "newest_first"}],
                        "answer": {"id": "why", "label": "Warum", "presentation": "synthesis"},
                        "fields": [{"id": "place", "label": "Anbieter", "role": "optional_if_available"},
                                   {"id": "clip", "label": "Vidara Clip", "kind": "source_link", "role": "optional_if_available",
                                    "link_authority": "publisher", "request_excerpt": SAVED, "site": "vidara.com", "word": "Clip"}]}}]})
            packet = "\n".join(str(block.get("text", "") if isinstance(block, dict) else block) for message in options["messages"]
                               for block in (message["content"] if isinstance(message["content"], list) else [message["content"]]))
            pages_shown = dict(re.findall(r"^=== PAGE (P\d+)\n(.*?)(?=^=== PAGE |\Z)", packet, re.S | re.M))
            answers.append(pages_shown)
            items = []
            for name, service, address in ((labelled, "Casa Verde", FRONT), (newest, "Lumora", DATED)):
                page = next((page for page, shown in pages_shown.items()
                             if shown.startswith(f"url: {address}\n") and name in shown.splitlines()), None)
                if page:
                    lines = pages_shown[page].splitlines()
                    dated = lines[lines.index(name) - 1] if service == "Lumora" else None
                    items.append({"outcome": "new", "name": name, "facts": [
                        {"field": "why", "text": f"Neu bei {service}.", "page": page, "quote": name},
                        {"field": "place", "text": service, "page": page, "quote": name},
                        *([{"field": "day", "text": dated, "page": page, "quote": f"{dated} {name}",
                            "start": days[-1].isoformat()}] if dated else [])]})
            return call("present_research_answer", {"items": items})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": f"web:named-{noun}", "text": question})
    assert response.status_code == 200
    answer = response.json()["text"]
    assert len(answers) == 1, (answer, reads)
    shown = [line for page in answers[0].values() for line in page.splitlines()]
    assert newest in shown and labelled in shown, (answers, reads)
    # The oldest dates never take the place of the newest ones.
    assert names[0] not in answer
    items = [url for batch in reads for url in batch if "/item/" in url]
    assert any("lumora.com" in url for url in items) and any("casaverde.com" in url for url in items), reads
    assert newest in answer and labelled in answer, answer
    # The dated item comes first, with its own date and never on the other one.
    assert answer.index(newest) < answer.index(labelled), answer
    assert f"{days[-1]:%b} {days[-1].day}" in answer[answer.index(newest):answer.index(labelled)], answer
    assert "https://vidara.com/0" in answer, (answer, reads)
