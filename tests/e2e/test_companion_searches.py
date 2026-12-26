"""Every planned search runs at once, whatever else the plan asks for, and saved pages never replace it."""
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from urllib.parse import parse_qs, urlsplit

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, turn_relationship_reply, workflow_provider_reply

ENGINE, FOUND = "https://one.test/find?q=", "https://guide.test/markt"
EVENT, SKY = "Weihnachtsmarkt am Hafen, 18:00 Uhr", "Schneefall, minus 2 Grad"
OWN = "https://haus.test/zeiten"
CLICKS = ("browser_open", "browser_snapshot", "browser_click_id")
QUERIES = ["ville sorties samedi", "ville marché samedi"]


@pytest.mark.parametrize("other", ["weather", "action", "clicks", "follow_up", "open_required", "only_clicks",
                                   "deep", "deep_clicks", "page_clicks", "page_action", "file", "with_a_page", "twice", "saved_beside"])
def test_every_planned_search_runs(tmp_path, monkeypatch, other):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import browser_config
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", ENGINE + "{searchTerms}")
    monkeypatch.setattr(browser_config, "_refused_until", {})
    monkeypatch.setattr(browser_config, "_refusal_waits", {})
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    log = []

    def document(url):
        if not url.startswith(ENGINE):
            return {"url": url, "document_title": "Hafen", "atomic_text_capture": True, "links": [], "text": EVENT}
        return {"url": url, "document_title": f"{parse_qs(urlsplit(url).query)['q'][0]} - Recherche", "text": "Hafenmarkt",
                "atomic_text_capture": True, "publisher_collection": True, "links": [
                    {"text": "Hafenmarkt", "url": FOUND, "listing_content_link": True, "text_char_start": 0, "text_char_end": 10}]}

    def read(invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        log.append(("read", urls))
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": [document(url) for url in urls],
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url, "requested_url": url} for url in urls]})

    def forecast(invocation):
        log.append(("weather", None))
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"summary": SKY})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    for name in CLICKS:
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3, capability_tags=("web",),
            input_schema={"type": "object", "properties": {}}), lambda invocation: pytest.fail("nothing asked for a click"))
    registry.register(ToolSpec("weather_forecast", "Weather", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("weather",), input_schema={"type": "object", "properties": {"place": {"type": "string"}}}), forecast)
    weather = other == "weather"
    follow_up, saved_beside = other == "follow_up", other == "saved_beside"
    clicks = CLICKS if follow_up or "clicks" in other or other in {"open_required", "twice"} else ()
    reader = [] if other == "only_clicks" else ["browser_read_pages"]
    tools = ["browser_read_pages", *(["weather_forecast"] if weather else [])]
    earlier, again = [], []

    @dataclass
    class Model:
        model: str = "saved"
        reasoning_effort: str = "medium"

        def create(self, **options):
            if reply := turn_relationship_reply(options, "follow_up", effect="continue" if saved_beside else "background_follow_up",
                                                  background_reference="samedi"):
                return reply
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text(json.dumps({"evidence_policy": "mixed", "web_action": "live_research", "confidence": 1,
                    "requested_tool_names": tools, "required_tool_names": tools} if saved_beside and "done" in earlier else {
                    "capabilities": [], "confidence": 1}))
            if not options.get("tools"):
                return text("[]")
            offered = [tool["name"] for tool in options["tools"]]
            log.append(("model", offered))
            step = sum(kind == "model" for kind, _ in log)
            if earlier == ["asking"]:
                if step == 1:
                    return call("request_tool_scope", {"capabilities": ["web"], "tool_names": tools, "required_tool_names": tools,
                        "required_outcomes": [{"id": "old", "kind": "fact", "description": "Le marché"}]})
                return call("browser_read_pages", {"pages": [{"url": FOUND, "read_kind": "text"}], "independent_pages": True}
                            ) if step == 2 else text(EVENT)
            if step == 1:
                plan = call("request_tool_scope", {"capabilities": ["web", *(["weather"] if weather else [])],
                    "tool_names": [*(tools if reader else ()), *clicks],
                    "required_tool_names": ["browser_open"] if other in {"open_required", "only_clicks"} else tools,
                    "initial_public_search": QUERIES,
                    **({"initial_public_pages": [OWN]} if "page" in other else {}),
                    **({"research_effort": "deep"} if "deep" in other else {}),
                    **({"artifact_extensions": [".txt"]} if other == "file" else {}),
                    "required_outcomes": [
                        {"id": "event", "kind": "fact", "description": "Sortie du samedi"},
                        *([{"id": "other", "kind": "fact" if weather else "action",
                            "description": "Ciel" if weather else "Réserver"}] if other in {"weather", "action", "page_action"} else [])]})
                if other == "with_a_page":
                    # The model opens a page in the same reply.
                    plan["content"].append({**call("browser_read_pages", {
                        "pages": [{"url": FOUND, "read_kind": "text"}], "independent_pages": True})["content"][0], "id": "beside"})
                again.append(plan["content"][0]["input"])
                return plan
            if step == 2 and other == "twice":
                return call("request_tool_scope", {**again[0], "initial_public_search": [f" {QUERIES[0].upper()} ", QUERIES[1]]})
            if step == 2 and follow_up:
                saved = [part.split('"')[0] for part in json.dumps(options["messages"]).replace("\\", "").split('"invocation_id": "')[1:]]
                earlier.append(next(name for name in saved if name.startswith("continuation:")))
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": tools, "evidence_policy": "retained",
                                                   "retained_receipt_ids": earlier[-1:]})
            if step == 2 and weather:
                return call("weather_forecast", {"place": "ville"})
            return text(f"{EVENT}. {SKY if weather else 'Rien n’est réservé.'}")

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        if follow_up or saved_beside:
            earlier.append("asking")
            first = client.post("/api/chat", json={"conversation_id": f"web:beside-{other}", "text": "Où est le marché ?"})
            for role, words in (("user", "Où est le marché ?"), ("bot", first.json()["text"])):
                assert client.post(f"/api/chat/history/web:beside-{other}/message", json={"role": role, "text": words}).status_code == 200
            earlier.append("done")
            log.clear()
        response = client.post("/api/chat", json={"conversation_id": f"web:beside-{other}", "text": "Que faire samedi en ville ?"})
    assert response.status_code == 200
    if other == "with_a_page":
        assert log.pop(1) == ("read", [FOUND])
    if other == "twice":
        assert sum(urls != [FOUND] for kind, urls in log if kind == "read") == 1, log
    # The searches follow the plan directly, in one batch and without another model call.
    # The page they find is opened in the same way, so no answer rests on a list of results.
    if other != "with_a_page":
        assert log.pop(2) == ("read", [FOUND]), log
    assert [kind for kind, _ in log[:3]] == ["model", "read", "model"], log
    assert [parse_qs(urlsplit(url).query)["q"][0] for url in log[1][1] if url != OWN] == QUERIES
    assert (OWN in log[1][1]) is ("page" in other)
    # They end nothing. The model still has its tools and the other part is still done.
    if not saved_beside:
        assert {*tools, *clicks} <= set(log[2][1]) and (("weather", None) in log) is weather, log
    assert EVENT.split(",")[0] in response.json()["text"], response.json()["text"]
    if follow_up:
        # The planner turned to saved pages. They join the new reads, and the page reader stays.
        assert earlier[-1].startswith("continuation:") and "browser_read_pages" in log[3][1], (earlier, log)
