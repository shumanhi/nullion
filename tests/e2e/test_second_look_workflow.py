"""A detail that the planned pages left open gets one more look. No request leaves the container."""
from dataclasses import dataclass
from datetime import UTC, datetime
import os
import re
from urllib.parse import parse_qs, urlsplit

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, quoted_item, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

ENGINE = "https://one.test/find?q="
ITEMS = {"光の壺": "$41", "Éclat noir": "$52"}


@pytest.mark.parametrize("case", ["found", "still_open", "complete", "open_list"])
def test_a_missing_detail_is_looked_up_once_before_the_answer(tmp_path, monkeypatch, case):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import browser_config
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", f"{ENGINE}{{searchTerms}}")
    monkeypatch.setattr(browser_config, "_refused_until", {})
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    lacking = () if case == "complete" else tuple(ITEMS)[1:]

    def page(site, name, price):
        body = "\n".join(filter(None, (name, "陶器", price)))
        return {"url": f"https://{site}{list(ITEMS).index(name)}.test/item", "document_title": name, "observed_title": name,
                "text": body, "atomic_text_capture": True, "links": []}

    makers = {name: page("maker", name, None if name in lacking else price) for name, price in ITEMS.items()}
    shops = {name: page("shop", name, None if case == "still_open" else price) for name, price in ITEMS.items()}
    own = {row["url"]: row for row in (*makers.values(), *shops.values())}
    reads, answers = [], []

    def opened(url):
        if url in own:
            return own[url]
        query = parse_qs(urlsplit(url).query)["q"][0]
        name = next(name for name in ITEMS if name in query)
        target = (shops if answers else makers)[name]["url"]
        return {"url": url, "document_title": f"{query} - 検索", "text": name, "atomic_text_capture": True,
                "publisher_collection": True, "links": [{"text": name, "url": target,
                "listing_content_link": True, "text_char_start": 0, "text_char_end": len(name)}]}

    def read(invocation):
        urls = [row["url"] for row in invocation.arguments["pages"]]
        reads.append(urls)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": [opened(url) for url in urls],
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url, "requested_url": url} for url in urls]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    choice = {"allow_alternative_items": True, "minimum": 2} if case == "open_list" else {
        "minimum": 2, "requested_subjects": [{"name": name, "evidence_name": name} for name in ITEMS]}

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
                    "initial_public_search": [{"outcome": "pots", "query": name, "fields": ["kind", "price"]} for name in ITEMS],
                    "required_outcomes": [{"id": "pots", "kind": "fact", "description": "壺の価格", "itemized": {
                        **choice, "fields": [{"id": "kind", "label": "素材"}, {"id": "price", "label": "価格"}]}}]})
            answers.append(options)
            seen = {url for batch in reads for url in batch}
            items = []
            for name, price in ITEMS.items():
                known = any(row["url"] in seen and price in row["text"] for row in (makers[name], shops[name]))
                items.append(quoted_item(options, "pots", name, kind="陶器", **({"price": price} if known else {})))
            return call("present_research_answer", {"items": items})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": f"web:look-{case}", "text": "光の壺と Éclat noir を比べてください。素材と価格は？"})
    assert response.status_code == 200
    reply, again = response.json()["text"], case in {"found", "still_open"}
    assert all(name in reply for name in ITEMS), (reply, reads)
    assert (ITEMS["Éclat noir"] in reply) is (case in {"found", "complete"}), (reply, reads)
    searched = [url for batch in reads for url in batch if url.startswith(ENGINE)]
    assert len(answers) == 1 + again and len(searched) == 2 + again, (reads, reply)


@pytest.mark.parametrize("case", ["found", "still_open", "settled", "unknown_link"])
def test_a_linked_page_with_the_fact_is_read_before_the_answer_is_written(tmp_path, monkeypatch, case):
    """An answer must not only point to the page with the fact. Once it is written, nothing is read for it again."""
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import browser_config
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", f"{ENGINE}{{searchTerms}}")
    monkeypatch.setattr(browser_config, "_refused_until", {})
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    overview, copy = "https://biblio.test/romans", "https://biblio.test/livre/7"
    shelf = "2 exemplaires disponibles"
    reads, answers = [], []

    def opened(url):
        row = {"url": url, "atomic_text_capture": True, "links": []}
        if url == copy:
            return {**row, "document_title": "光の本", "text": "光の本\n" + (shelf if case == "found" else "蔵書")}
        if url == overview:
            return {**row, "document_title": "小説", "text": "光の本", "links": [{"text": "光の本", "url": copy}]}
        return {**row, "document_title": "検索", "text": "光の本 蔵書", "publisher_collection": True, "links": [
            {"text": "光の本 蔵書", "url": overview, "listing_content_link": True, "text_char_start": 0, "text_char_end": 6}]}

    def read(invocation):
        urls = [row["url"] for row in invocation.arguments["pages"]]
        reads.append(urls)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": [opened(url) for url in urls],
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url, "requested_url": url} for url in urls]})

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
                    "initial_public_pages": [overview],
                    "required_outcomes": [{"id": "copy", "kind": "fact", "description": "光の本はありますか"}]})
            answers.append(options)
            if case == "settled" or any(copy in batch for batch in reads) and case == "found":
                quote = shelf if case == "found" else "光の本"
                shown = str(options["messages"])
                page = re.findall(r"P\d+", shown[:shown.rindex(quote)])[-1]
                return call("present_research_answer", {"answer": f"{quote} [{page}] [光の本]({copy})", "outcomes": [
                    {"id": "copy", "complete": True, "evidence": [{"page": page, "quote": quote}]}]})
            form = next(tool for tool in options["tools"] if tool["name"] == "present_research_answer")["input_schema"]["properties"]
            if case in {"found", "still_open"} and "open_first" in form and len(answers) == 1:
                wanted = re.findall(r"(P\d+-\d+) 光の本", str(options["messages"]))[-1:]
                return call("present_research_answer", {"pages_answer": "part_missing", "asked_words": "図書館にありますか", "open_first": wanted, "search_first": [], "answer": "", "outcomes": []})
            link = "https://ailleurs.test/livre" if case == "unknown_link" else copy
            line = f"確認できませんでした。[光の本]({link})"
            return call("present_research_answer", {"answer": line, "outcomes": [
                {"id": "copy", "complete": False, "still_open": line, "evidence": []}]})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": f"web:linked-{case}", "text": "光の本は図書館にありますか"})
    assert response.status_code == 200
    reply, again = response.json()["text"], case in {"found", "still_open"}
    assert sum(copy in batch for batch in reads) == again and len(answers) == 1 + again, (reads, reply)
    assert (shelf in reply) is (case == "found"), reply


@pytest.mark.parametrize("case", ["refused", "opened", "no_worker"])
def test_the_site_worker_takes_over_when_the_named_site_refuses_its_search_page(tmp_path, monkeypatch, case):
    """An outdated address of a site's own search must not end a question about that site."""
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import browser_config
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", f"{ENGINE}{{searchTerms}}")
    monkeypatch.setattr(browser_config, "_refused_until", {})
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    old, shelf, runs, answers = "https://catalogue.test/find/livre", "2 exemplaires disponibles", [], []

    def page(url, body):
        return {"url": url, "document_title": "光の本", "text": body, "atomic_text_capture": True, "links": []}

    def read(invocation):
        urls = [row["url"] for row in invocation.arguments["pages"]]
        failed = {url for url in urls if url == old and case != "opened"}
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection",
            "documents": [{} if url in failed else page(url, "光の本 蔵書") for url in urls],
            "pages": [{"status": "failed", "failure_reason": "source_error", "status_code": 403, "read_kind": "text",
                       "requested_url": url} if url in failed else
                      {"status": "completed", "read_kind": "text", "page_url": url, "requested_url": url} for url in urls]})

    def work(invocation):
        runs.append(invocation.arguments)
        url = "https://biblio.test/livre/7"
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": [page(url, "光の本\n" + shelf)],
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url, "requested_url": url}]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    if case != "no_worker":
        registry.register(ToolSpec("browser_run_task", "Work on a site", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
            capability_tags=("web",), input_schema={"type": "object", "properties": {"task": {"type": "string"}}}), work)

    @dataclass
    class Model:
        model: str = "saved"
        reasoning_effort: str = "medium"

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            names = {tool["name"] for tool in options.get("tools") or ()}
            if not names:
                return text("[]")
            if "browser_run_task" in names and not runs:
                return call("browser_run_task", {"task": "光の本"})
            if "present_research_answer" not in names:
                return call("request_tool_scope", {"capabilities": ["web"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_search": ["光の本 図書館"], "named_site_search_pages": [old],
                    "required_outcomes": [{"id": "copy", "kind": "fact", "description": "光の本はありますか"}]})
            answers.append(options)
            if runs:
                shown = str(options["messages"])
                found = re.findall(r"P\d+", shown[:shown.rindex(shelf)])[-1]
                return call("present_research_answer", {"answer": f"{shelf} [{found}]", "outcomes": [
                    {"id": "copy", "complete": True, "evidence": [{"page": found, "quote": shelf}]}]})
            # The writer decides before it writes. Without its wish an opened website is not used, and without a worker
            # nobody can ask for one.
            assert ("find_on_site_first" in options["tools"][0]["input_schema"]["properties"]) is (case != "no_worker")
            if case == "refused":
                return call("present_research_answer", {"pages_answer": "part_missing", "asked_words": "図書館にありますか", "find_on_site_first": "光の本 蔵書", "answer": "", "outcomes": [
                    {"id": "copy", "complete": False, "still_open": "蔵書", "evidence": []}]})
            line = "確認できませんでした。"
            return call("present_research_answer", {"answer": line, "outcomes": [
                {"id": "copy", "complete": False, "still_open": line, "evidence": []}]})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": f"web:site-{case}", "text": "光の本は図書館にありますか"})
    assert response.status_code == 200
    reply = response.json()["text"]
    assert len(runs) == (case == "refused"), (runs, reply)
    assert (shelf in reply) is (case == "refused"), reply
