"""A plan that lists journeys one by one still gets the whole timetable, or at least a written answer, in the web chat."""
import json
from datetime import UTC, datetime

import pytest

TABLE = "\n".join([
    "|".join(["-", "Zug", *(str(700 + n) for n in range(12))]),
    "|".join(["0", "Hafen", "8 38", "8 59", "9 14", "9 35", "9 58", "10 14", "10 35", "11 14", "11 35", "12 48", "1 50", "2 10"]),
    "|".join(["50", "Burg", "9 52", "-", "-", "10 52", "-", "-", "11 52", "-", "12 52", "2 16", "-", "-"]),
])
NOTICE = "Die Züge von Hafen nach Burg fahren am Mittwoch stündlich ab 9:35."


@pytest.mark.parametrize("table", [True, False])
def test_journeys_planned_one_by_one_are_answered_from_the_page(tmp_path, monkeypatch, table):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime, url = isolate(tmp_path, monkeypatch), "https://bahn.test/plan"
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))

    def read(call_):
        opened = [page["url"] for page in call_.arguments["pages"]]
        return ToolResult(call_.invocation_id, call_.tool_name, "completed", {
            "status": "completed", "result_kind": "browser_page_collection",
            "pages": [{"status": "completed", "requested_url": link, "page_url": link, "read_kind": "text"} if link == url else
                      {"status": "failed", "requested_url": link, "read_kind": "text", "failure_reason": "source_error"}
                      for link in opened],
            "documents": [{"url": url, "text": TABLE if table else NOTICE}] if url in opened else []})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Read pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                               capability_tags=("web",), independent_batch=("pages", "independent_pages"),
                               input_schema=page_read_batch_schema()), read)
    registry.register(ToolSpec("weather_forecast", "Read a forecast", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                               capability_tags=("weather",)), lambda call_: weather.append(1) or ToolResult(
        call_.invocation_id, call_.tool_name, "completed", {"resolved_location": "Burg", "source_url": "https://wetter.test/burg",
            "daily": [{"date": "2026-12-30", "summary": "Regen", "temperature_max_f": 41.0, "temperature_min_f": 30.0}]}))
    forms, weather, planned = [], [], []

    class Model:
        def create(self, **kw):
            tools = {tool["name"]: tool["input_schema"]["properties"] for tool in kw.get("tools") or ()}
            writer = tools.get("present_research_answer")
            if writer is not None and weather:
                forms.append(sorted(writer))
                if "outcomes" in writer:
                    quote = "[2] Burg|[6] 10 52" if table else NOTICE
                    return call("present_research_answer", {"answer": "Ab Hafen 9:35. In Burg regnet es bei 41 °F.", "outcomes": [
                        {"id": "zuege", "complete": True, "evidence": [{"page": "P1", "quote": quote}]}]})
                return call("present_research_answer", {"items": []})
            if (reply := workflow_provider_reply(kw, completion=True)) is not None:
                return reply
            if "weather_forecast" in tools and planned:
                return call("weather_forecast", {"location_text": "Burg"})
            planned.append(1)
            names = ["browser_read_pages", "weather_forecast"]
            return call("request_tool_scope", {"capabilities": ["web", "weather"], "tool_names": names,
                "required_tool_names": names, "evidence_policy": "fresh", "named_site_search_pages": [url],
                "initial_public_search": ["Hafen Burg Fahrplan"],
                "required_outcomes": [
                    {"id": "wetter", "kind": "fact", "description": "Wetter in Burg"}, {
                    "id": "zuege", "kind": "fact", "description": "Züge von Hafen nach Burg", "itemized": {"fields": [
                        {"id": "abfahrt", "label": "Abfahrt", "kind": "fact"},
                        {"id": "preis", "label": "Preis", "kind": "fact"}]}}]})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        reply = client.post("/api/chat", json={"text": "Welche Züge fahren von Hafen nach Burg, und wie wird das Wetter?",
                                               "conversation_id": "web:zuege"}).json()["text"]
    assert "Ab Hafen 9:35." in reply and "41 °F" in reply, (reply, forms)
    # With the timetable open, no list of single journeys is asked for at all.
    assert forms and "outcomes" in forms[-1] and (not table or all("outcomes" in form for form in forms)), json.dumps(forms)
