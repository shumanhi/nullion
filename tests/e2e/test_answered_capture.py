"""An answered native capture reaches the actual Web reply and the saved turn."""
import json
import os

import pytest
from fastapi.testclient import TestClient

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import quoted_item, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize("prompt", ["山の料金を確認してください", "Consulta la tarifa de la montaña"])
@pytest.mark.parametrize("itemized", [False, True, "pair", "mixed", "attributes", "shared", "context", "normalized", "timed", "timeout"])
def test_captured_result_survives_publication(tmp_path, monkeypatch, prompt, itemized):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    interrupted = itemized == "timeout"
    if interrupted:
        itemized = "timed"
    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    registry = ToolRegistry()
    reads = []
    url = "https://example.test/mountain"
    helper = []
    names_in_scope = ["browser_run_task"]
    if itemized == "mixed":
        url += "?location=" + "ab" * 950
        names_in_scope.append("browser_find")

        def locate(inv):
            helper.append(inv.invocation_id)
            return ToolResult(inv.invocation_id, inv.tool_name, "completed",
                              {"result_kind": "browser_find", "matches": [{"control_index": 3}]})

        registry.register(ToolSpec("browser_find", "Localizar", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
            False, 3, capability_tags=("web",), input_schema={"type": "object"}), locate)

    def capture(inv):
        reads.append(inv.invocation_id)
        offers_on_page = ["山 42 EUR"]
        if itemized in ("pair", "shared"):
            offers_on_page.append("湖 65 EUR")
        if itemized == "shared":
            offers_on_page.append("Départ 2026-12-20\nDec 20")
        if itemized in ("attributes", "normalized", "timed"):
            from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
            from nullion.plugins.browser_plugin.browser_use_adapter import BrowserReport, PageEvidence

            values = ["山", "42 EUR", "Heure locale\n20 décembre 2026" if itemized == "attributes"
                      else "Today, Sunday, Dec 20, 2026"]
            if itemized == "timed":
                values.extend(["18:15\n内", "19:30\n外"])
            quote = "\n".join(values)
            capture = PageEvidence("member", BrowserPolicy())
            capture.pages = [dict(source_id=0, text_lines=quote.splitlines(), text=quote, visible_text=quote,
                                  captured_at=100, path="", controls=[], url=url,
                                  # A page about one item: its name is the main heading, and the rest stands under it.
                                  subject=((0, 1), (1, len(quote))))]
            rows = [dict(label=value, value=value, text_selection=dict(source_id=0, start_line=0, end_line=len(quote.splitlines()) - 1),
                         **({"semantic_role": "attribute", "entity_index": 0} if i else {"semantic_role": "entity"}))
                    for i, value in enumerate(values)]
            if itemized == "timed":
                rows[2].pop("entity_index")
                rows[2].update(semantic_role="context", entity_indices=[0])
            capture.retain(BrowserReport(goal_status="answered", next_action="report", observations=rows))
            return ToolResult(inv.invocation_id, inv.tool_name, "completed",
                              capture.result(error=None, elapsed=1, steps=1, done=True))
        return ToolResult(inv.invocation_id, inv.tool_name, "completed", {
            "result_kind": "source_observations", "report_status": "completed", "goal_status": "answered",
            "next_action": "report", "completion_scope": "tool_step", "page_url": url,
            "observations": [{"value": value, "quote": value, "source_id": 7,
                              **({"semantic_role": "context", "native_entity_indices": [0, 1],
                                  "control_index": 5, "control_state": {"observed_property": "label"}}
                                 if itemized == "shared" and i == 2 else
                                 {"semantic_role": "context" if itemized == "context" else "entity"}),
                              "source_url": url, "captured_at": 100} for i, value in enumerate(offers_on_page)],
        })

    registry.register(ToolSpec("browser_run_task", "Observar", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=("web",), input_schema={"type": "object"}), capture)
    offers = []
    requirement = {"id": "rate", "kind": "fact", "description": prompt}
    if itemized:
        requirement["itemized"] = {"allow_alternative_items": itemized in ("pair", "shared"), "fields": [
            {"id": "amount", "label": "料金", "kind": "fact", "required": True}]}

    if itemized in ("pair", "shared"):
        requirement["itemized"]["minimum"] = 2

    if itemized == "timed":
        requirement["itemized"]["timing"] = [{"id": "date", "label": "開始", "mode": "window",
            "event": "schedule", "role": "required_for_inclusion", "precision": "time",
            "date_window": {"start": "2026-12-20", "end": "2026-12-20", "match": "schedule",
                            "start_time": "18:00", "end_time": "19:00", "timezone": "Asia/Tokyo"}}]
    if itemized in ("attributes", "shared", "normalized"):
        requirement["itemized"]["timing"] = [{"id": "date", "label": "日付", "mode": "window",
            "event": "schedule", "role": "required_for_inclusion", "precision": "day",
            "date_window": {"start": "2026-12-20", "end": "2026-12-20", "match": "schedule"}}]

    class Model:
        def create(self, **options):
            if protocol := workflow_provider_reply(options, completion=True):
                return protocol
            names = [t["name"] for t in options.get("tools", [])]
            if not names:
                return text("{}")
            offers.append(names)
            if len(offers) == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": names_in_scope,
                    "required_tool_names": ["browser_run_task"], "evidence_policy": "fresh",
                    "required_outcomes": [requirement]})
            if itemized == "mixed" and len(offers) == 2:
                return call("browser_find", {})
            if len(offers) == 2 + len(helper):
                return call("browser_run_task", {})
            if interrupted and len(offers) >= 3:
                raise TimeoutError("provider interrupted")
            if len(offers) == 3 + len(helper) and "present_research_answer" in names:
                if itemized:
                    if itemized == "mixed":
                        assert helper
                    day = {"quote": "Dec 20", "start": "2026-12-20"}
                    if itemized == "attributes":
                        day["quote"] = "20 décembre 2026"
                    if itemized == "timed":
                        day = {"quote": "18:15", "start": "2026-12-20T18:15"}
                    dated = {"date": day} if itemized in ("attributes", "normalized", "timed", "shared") else {}
                    rows = [("山", "42 EUR"), ("湖", "65 EUR")][:2 if itemized in ("pair", "shared") else 1]
                    return call("present_research_answer", {"items": [
                        quoted_item(options, "rate", name, amount=amount, **dated) for name, amount in rows]})
                return call("present_research_answer", {"answer": "山 42 EUR [P1]", "outcomes": [
                    {"id": "rate", "complete": True, "evidence": [{"page": "P1", "quote": "山 42 EUR"}]}]})
            return text("No result")

    conversation = "web:source-ids"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": conversation, "text": prompt})
        reply = response.json()["text"]
        if interrupted:
            assert len(reads) == 1 and "18:15" in reply and url in reply, reply
            assert "2026" in reply and "19:30" not in reply and "Source excerpts" in reply, reply
            saved, = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")
            assert saved["assistant_reply"] == reply and not saved["response_fulfilled"]
            return
        assert len(reads) == 1 and len(offers) == 3 + int(itemized == "mixed") and "42 EUR" in reply and url in reply, (offers, reply)
        turns = [e for e in runtime.store.list_conversation_events(conversation)
                 if e.get("event_type") == "conversation.chat_turn"]
        assert "42 EUR" in turns[-1]["assistant_reply"]
        if itemized in ("attributes", "normalized", "timed"):
            if itemized == "timed":
                assert "18:15" in reply or "6:15" in reply, reply
            else:
                assert "山" in reply and "Dec 20" in reply, reply
            event, = runtime.store.list_recent_conversation_events(
                conversation, event_type="conversation.research_items_verified")
            assert event["complete_items"] == 1 and not event.get("rejected_bindings")
        if itemized == "shared":
            assert "Dec 20" in reply, reply
            event, = runtime.store.list_recent_conversation_events(
                conversation, event_type="conversation.research_items_verified")
            assert event["complete_items"] == 2 and not event.get("rejected_bindings")
        if itemized in ("pair", "shared"):
            assert "65 EUR" in reply and "65 EUR" in turns[-1]["assistant_reply"]
        assert turns[-1]["response_fulfilled"]


@pytest.mark.parametrize("path,finish", [
    ("preflight", True), ("scope", False), ("scope", True), ("repair", False), ("repair", True), ("inspect", True),
    ("inspect-progress", True), ("alternate-controls", False), ("alternate-controls", True), ("view-control", False), ("view-scalar", False), ("view-summary", True), ("find-trail", True), ("native-only", True), ("read-once", True), ("read-once", False), ("read-once-inspect", True), ("read-once-inspect", False), ("read-once-click", True), ("snapshot-title", True), ("snapshot-title", False), ("code-controls", True), ("failed-control", True), ("inspect-preflight", True), ("inspection-unavailable", False),
    ("discovery", True), ("discovery", False), ("released", True), ("supplied", True), ("linked", True), ("unconfirmed", False), ("blocked-control", False), ("blocked-context", False), ("blocked-unchanged", False), ("targets", True), ("limit", False),
])
def test_publication_follows_interaction_and_uses_real_source_ids(tmp_path, monkeypatch, path, finish):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    choice = path == "view-control"
    summary = choice or path in {"view-summary", "view-scalar"}
    find_trail = path == "find-trail"
    read_once, inspect_late = path.startswith("read-once"), path == "read-once-inspect"
    click_late = path == "read-once-click"
    native_only = find_trail or read_once or path == "native-only"
    snapshot_title = summary or path == "snapshot-title"
    if snapshot_title or native_only:
        path = "alternate-controls"
    blocked = path == "failed-control"
    via_code = blocked or path == "code-controls"
    if via_code:
        path = "alternate-controls"
    rejected = path == "inspection-unavailable"
    monkeypatch.setenv("NULLION_CODE_MODE", "on" if rejected or via_code else "off")
    if path == "targets":
        monkeypatch.setenv("NULLION_REPEATED_TOOL_FAILURE_LIMIT", "2")
    names = ["browser_run_task", "browser_read_pages", "browser_snapshot", "browser_extract_text", "browser_click_id"]
    if native_only:
        names = ["browser_snapshot", "browser_click_id", "browser_read_pages"]
        if find_trail:
            names.append("browser_find")
    url = "https://example.test/mountain"
    prompt = "山の料金を確認してください" + (" " + url if path in ("supplied", "targets") else "")
    registry, reads, offers = ToolRegistry(), [], []
    inspection_count = {"inspect": 1, "inspect-progress": 3, "inspect-preflight": 1}.get(path, 0)
    captures = []
    requirement = {"id": "rate", "kind": "fact", "description": prompt, "itemized": {
        "fields": [{"id": "amount", "kind": "fact", "label": "料金", "required": True}]}}

    if summary and finish:
        requirement["itemized"]["fields"][0]["presentation"] = "synthesis"

    def observe(inv):
        reads.append(inv.tool_name)
        if inv.tool_name == "browser_find":
            return ToolResult(inv.invocation_id, inv.tool_name, "completed", {"session_id": "current",
                "elements": [], "observation_coverage": {"kind": "element_label_preview", "complete": True}})
        if blocked and inv.tool_name == "browser_click_id":
            return ToolResult(inv.invocation_id, inv.tool_name, "failed", {
                "session_id": "current", "reason": "未確認", "option_activated": False,
                "recovery": {"kind": "inspect_current_state", "tool_names": ["browser_snapshot"]}}, "未確認")
        if inv.tool_name == "browser_extract_text":
            return ToolResult(inv.invocation_id, inv.tool_name, "completed", {
                "url": url, "page_url": url, "text": "山の展示 42 EUR", "session_id": "current"})
        if inv.tool_name == "browser_snapshot":
            captures.append(inv.invocation_id)
            if snapshot_title:
                detail = url + "/detail"
                return ToolResult(inv.invocation_id, inv.tool_name, "completed", {
                    "session_id": "current", "page_url": detail, "snapshot": {
                        "url": detail, "title": "北の展示", "scope_selector": "main", "page_text_excerpt": "" if choice else "本日休業" if summary else "北の展示 42 EUR" if finish else "別の展示 42 EUR",
                        "elements": [{"element_id": "b", "text": "本日休業" if choice else "料金", "disabled": not choice, "role": "button", "visible": True}]}})
            return ToolResult(inv.invocation_id, inv.tool_name, "completed", {
                "session_id": "current", "page_url": url, "snapshot": {"url": url, "lines": ["山の展示", "地図", "開館時間"], "elements": [
                    {"element_id": "b", "text": "料金", "role": "button", "visible": True}]}})
        if read_once and inv.tool_name == "browser_click_id":
            return ToolResult(inv.invocation_id, inv.tool_name, "completed", {"session_id": "current", "url": url})
        result = {"result_kind": "browser_page_collection", "completed_pages": 1, "requested_pages": 1,
                  "pages": [{"page_url": url, "requested_url": url, "status": "completed", "read_kind": "text"}],
                  "documents": [{"url": url, "document_title": "山の展示",
                                 "text": "山の展示 42 EUR" if reads.count("browser_click_id") < 2 else "山の展示 55 EUR"}]}
        if path == "targets" and len(reads) <= 2:
            target = inv.arguments["pages"][0]["follow_link_text"]
            result.update(completed_pages=0, documents=[], pages=[{
                "page_url": url, "requested_url": url, "read_kind": "detail", "status": "failed",
                "failure_scope": "invocation", "failure_reason": "source_link_unavailable",
                "read_constraints": {"follow_link_text": target}}])
            return ToolResult(inv.invocation_id, inv.tool_name, "failed", result, "未確認")
        if path == "linked" and len(reads) == 1:
            captures.append(inv.invocation_id)
            directory = url + "/index"
            result["pages"] = [{"page_url": directory, "requested_url": directory,
                                "status": "completed", "read_kind": "text"}]
            result["documents"] = [{"url": directory, "text": "案内", "links": [{"url": url, "text": "料金"}]}]
        if inv.tool_name == "browser_run_task":
            if path in ("blocked-context", "blocked-unchanged"):
                return ToolResult(inv.invocation_id, inv.tool_name, "completed", {
                    "result_kind": "source_observations", "page_url": url, "report_status": "blocked",
                    "goal_status": "blocked", "next_action": "report", "current_source_id": 17,
                    **({"failure_reason": "same_action_on_unchanged_page"} if path == "blocked-unchanged" else {}),
                    "blocker": "private reasoning", "sources": [{"source_id": 17, "page_url_ref": True, "captured_at": 12.}],
                    "observations": [{"source_index": 0, "evidence_kind": "source_blocker",
                                      "value": message, "quote": message,
                                      **({"semantic_role": "interface_control",
                                          "text_selection": {"source_id": 17, "start_line": 3, "end_line": 4}}
                                         if index else {"semantic_role": "context"})}
                                     for index, message in enumerate(("施設案内\n選択が必要", "日時\n未入力"))] + [{
                                         "source_index": 0, "control_index": 7, "semantic_role": "interface_control",
                                         "evidence_kind": "source_blocker", "value": "検索", "quote": "検索",
                                         "control_state": {"visible": True, "disabled": False, "tag": "BUTTON",
                                                           "observed_property": "text", "text": "検索"}}]})
            if path == "blocked-control":
                return ToolResult(inv.invocation_id, inv.tool_name, "completed", {
                    "result_kind": "source_observations", "page_url": url, "report_status": "blocked",
                    "goal_status": "blocked", "next_action": "report", "current_source_id": 17,
                    "failure_reason": "same_action_on_unchanged_page", "blocker": "private reasoning",
                    "observations": [{"source_id": 17, "source_url": url, "captured_at": 12.0,
                        "control_index": 0, "semantic_role": "interface_control", "evidence_kind": "source_blocker",
                        "value": "出発地", "quote": "出発地", "control_state": {
                            "label": "出発地", "visible": True, "tag": "INPUT", "value": "", "observed_property": "label"}}]})
            if path == "unconfirmed":
                return ToolResult(inv.invocation_id, inv.tool_name, "completed", {
                    "result_kind": "source_observations", "page_url": url, "report_status": "blocked",
                    "goal_status": "blocked", "next_action": "report", "observations": [],
                    "performance": {"unconfirmed_dispatches": 1},
                    "failure_reason": "browser_interaction_interrupted"})
            if path == "released" and len(reads) == 1:
                return ToolResult(inv.invocation_id, inv.tool_name, "completed", {
                    "result_kind": "source_observations", "page_url": url, "report_status": "partial",
                    "goal_status": "partial", "completion_scope": "tool_step",
                    "browser_tab_cleanup": {"verified": True, "closed_count": 1},
                    "continuation": {"kind": "alternative_source", "tool_names": ["browser_run_task"],
                                     "source_url": url, "pending_controls": [{"source_id": 4, "control_index": 1}]}})
            strategy = {"kind": "native_read_preflight", "continuation": {"execution_kind": "adaptive_interaction"}}
            preflight = {"completion_scope": "tool_step", "strategy": strategy}
            if inv.arguments.get("url") == url + "/missing":
                return ToolResult(inv.invocation_id, inv.tool_name, "failed", {
                    **preflight, "executed": False, "execution_scope": "delegated_interaction",
                    "result_kind": "browser_page_collection", "pages": [{
                        "requested_url": url + "/missing", "status": "failed", "status_code": 404,
                        "failure_scope": "source", "failure_reason": "source_error"}],
                    "failure_reason": "source_error"}, "HTTP 404")
            if path == "alternate-controls":
                result["documents"][0]["text"] = "山の展示 案内"
            if rejected:
                # A different page opened, but did not supply a document or a price.
                result["documents"] = []
            strategy["continuation"]["native_step"] = {"tool_name": "browser_snapshot", "arguments": {"url": url}}
            result.update(preflight)
            if path == "inspect-preflight":
                result["session_id"] = "current"
        return ToolResult(inv.invocation_id, inv.tool_name, "completed", result)

    for name in names:
        registry.register(ToolSpec(name, "Observar", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
            capability_tags=("web",), code_mode_allowed=(rejected and name != "browser_run_task") or (via_code and name == "browser_click_id"),
            input_schema={"type": "object"}), observe)

    class Model:
        def create(self, **options):
            if protocol := workflow_provider_reply(options, completion=True):
                return protocol
            tools = [t["name"] for t in options.get("tools", [])]
            if not tools:
                return text("{}")
            offers.append(tools)
            if len(offers) == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": names,
                    "required_tool_names": ["browser_read_pages"] if native_only else ["browser_read_pages" if path in ("supplied", "targets") else "browser_run_task"],
                    "evidence_policy": "fresh", "required_outcomes": [requirement]})
            if rejected:
                if len(offers) == 2:
                    return call("browser_run_task", {"url": url + "/missing"})
                if len(offers) == 3:
                    opened = call("browser_run_task", {"url": url})
                    opened["content"][0]["id"] = "other-page"
                    return opened
                if len(offers) == 4:
                    attempt = call("code_mode", {"tool_names": ["inspect_retained_evidence"], "code":
                        "call_tool('inspect_retained_evidence', {'requests': []})"})
                    attempt["content"][0]["id"] = "inspection-attempt"
                    return attempt
                if "present_research_answer" in tools:
                    return call("present_research_answer", {"items": []})
                return text("未確認")
            if path == "targets" and len(reads) < 3:
                request = {"url": url, "read_kind": "text"}
                if len(reads) < 2:
                    request.update(read_kind="detail", follow_link_text=("入口", "料金")[len(reads)])
                return call("browser_read_pages", {"pages": [request]})
            if path == "linked" and len(offers) == 3:
                block = next(b["text"] for msg in options["messages"] for b in msg["content"]
                             if b.get("text", "").startswith("Unopened links from current pages"))
                (destination, (link,)), = json.loads(block.splitlines()[-2]).items()
                assert link["invocation_id"] == captures[0] and link["json_pointer"] == "/documents/0/links/0/url"
                return call("browser_read_pages", {"pages": [{"url": destination, "read_kind": "text"}]})
            if path == "linked" and len(offers) == 2:
                return call("browser_run_task", {"url": url + "/index"})
            if path == "supplied" and len(offers) == 2:
                return call("browser_read_pages", {"pages": [{"url": url, "read_kind": "text"}]})
            if path == "discovery":
                if len(offers) == 2:
                    return call("browser_read_pages", {"pages": [{"url": url, "read_kind": "text"}]})
                if len(offers) == 3:
                    assert "browser_snapshot" in tools and "browser_run_task" in tools
                    return call("browser_run_task", {"url": url}) if finish else text("山の展示")
                if len(offers) == 4 and finish:
                    return text("山の展示")
            if blocked and "browser_click_id" in reads:
                return text("未確認")
            if native_only and reads[-1:] == ["browser_click_id"]:
                return call("browser_read_pages", {"pages": [{"url": url, "read_kind": "text"}]})
            if inspect_late and len(offers) == 6:
                return call("inspect_retained_evidence", {"requests": [
                    {"invocation_id": captures[-1], "json_pointer": "/snapshot/lines/0"}]})
            if click_late and len(offers) == 6:
                return call("browser_click_id", {"session_id": "current", "element_id": "b"})
            if read_once and not finish and reads[-1:] == ["browser_read_pages"]:
                return text("山の展示")
            if native_only and "browser_click_id" not in reads:
                if len(offers) == 2:
                    return call("browser_snapshot", {"url": url})
                if find_trail and reads.count("browser_find") < 2:
                    return call("browser_find", {"selector": "form" if len(reads) == 1 else "input"})
                if "Work from the latest live controls" not in str(options["system"]):
                    return text("未確認")
                assert "browser_click_id" in tools and "element_id" in str(options["messages"])
                return call("browser_click_id", {"session_id": "current", "element_id": "b"})
            if path == "alternate-controls" and "browser_click_id" not in reads:
                if len(offers) == 2:
                    return call("browser_run_task", {"url": url + "/missing"})
                if len(offers) == 3:
                    return call("browser_run_task", {"url": url})
                if len(offers) == 4:
                    return call("browser_snapshot", {"url": url})
                if snapshot_title:
                    if "present_research_answer" not in tools:
                        return text("確認")
                    amount = "本日休業" if summary else "42 EUR"
                    return call("present_research_answer", {"items": [
                        quoted_item(options, "rate", name, amount=amount)
                        for name in ["北の展示", *([] if finish or summary else ["別の展示"])]]})
                if len(offers) == 5 or finish and len(offers) in (6, 7):
                    return call("inspect_retained_evidence", {"requests": [
                        {"invocation_id": captures[-1], "json_pointer": f"/snapshot/lines/{len(offers) - 5}"}]})
                if "present_research_answer" in tools:
                    if finish:
                        assert tools.count("present_research_answer") == 1
                        assert "browser_click_id" in str(options["messages"][-1])
                        if via_code:
                            assert "code_mode" in tools
                            return call("code_mode", {"tool_names": ["browser_click_id"], "code":
                                "call_tool('browser_click_id', {'session_id': 'current', 'element_id': 'b'})"})
                        assert "browser_click_id" in tools, tools
                        assert captures[-1] in str(options["messages"][-1]) and "element_id" in str(options["messages"][-1])
                        return call("browser_click_id", {"session_id": "current", "element_id": "b"})
                    return call("present_research_answer", {"items": []})
                return text("未確認")
            if len(offers) == 2:
                return call("browser_run_task", {"url": url + "/missing" if path == "repair" else url})
            if inspection_count:
                if len(offers) == 3:
                    return call("browser_snapshot", {"url": url})
                if path == "inspect-preflight" and len(offers) == 4:
                    return call("browser_run_task", {"url": url})
                index = len(offers) - 4 - int(path == "inspect-preflight")
                if 0 <= index < inspection_count:
                    assert "inspect_retained_evidence" in tools
                    pointer = "/snapshot/elements" if path == "inspect" else f"/snapshot/lines/{index}"
                    return call("inspect_retained_evidence", {"requests": [
                        {"invocation_id": captures[0], "json_pointer": pointer}]})
                if index == inspection_count:
                    return text("山の展示")
            if len(offers) == 3 and path == "released":
                assert "browser_run_task" in tools
                return call("browser_run_task", {"url": url, "task": "料金を確認"})
            if len(offers) == 3 and path == "scope":
                return call("request_tool_scope", {"capabilities": ["web"],
                    "tool_names": ["browser_extract_text", "browser_click_id"],
                    "required_tool_names": ["browser_run_task", "browser_extract_text"], "evidence_policy": "fresh",
                    "required_outcomes": [requirement]})
            if len(offers) == 3 and path == "repair":
                return call("browser_read_pages", {"pages": [{"url": url, "read_kind": "text"}]})
            if path == "limit":
                from nullion.research_budget import current_budget
                current_budget().finish_research("model_call_limit")
                return call("present_research_answer", {"items": []}) if "present_research_answer" in tools else text("未確認")
            if path in ("unconfirmed", "blocked-control", "blocked-context", "blocked-unchanged"):
                return text("未確認")
            if finish and not native_only and len(offers) == 4 and path not in ("preflight", "released", "linked"):
                if path == "scope":
                    return call("browser_extract_text", {})
                return call("browser_run_task", {"url": url})
            if finish and path == "scope" and len(offers) == 5 and "present_research_answer" not in tools:
                return call("browser_snapshot", {"url": url})
            if "present_research_answer" not in tools:
                return text("山の展示")
            return call("present_research_answer", {"items": [quoted_item(options, "rate", "山の展示", amount="42 EUR")]})

    conversation = "web:after-controls"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        reply = client.post("/api/chat", json={"conversation_id": conversation, "text": prompt}).json()["text"]
        if snapshot_title:
            if summary and finish:
                assert "料金 — 本日休業" not in reply, reply
            # What the page shows is the answer, also when it is no amount. An amount of another item is not.
            assert ("本日休業" if summary else "42 EUR") in reply and "404" not in reply, reply
            north = reply.partition("北の展示")[2].partition("別の展示")[0]
            assert "北の展示" in reply and ("42 EUR" in north) is (finish and not summary), reply
            saved, = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")
            # In each case one item has its proven answer. That is what was asked for.
            assert saved["assistant_reply"] == reply and saved["response_fulfilled"]
            return
        if click_late:
            # The page can show another price after a click, so it has to be read again before the answer.
            assert reads[-2:] == ["browser_click_id", "browser_read_pages"], (offers, reply)
            assert "browser_read_pages" in offers[6] and "present_research_answer" not in offers[6], offers
            assert "42 EUR" not in reply, (offers, reply)
            return
        if read_once:
            # The model ended its turn after the only page. From then on it can submit, also after another look
            # at the evidence. Ending the turn again is final.
            assert reads == ["browser_snapshot", "browser_click_id", "browser_read_pages"], (offers, reply)
            assert ["present_research_answer" in names for names in offers] == [False] * 5 + [True] * (1 + inspect_late), offers
            assert ("42 EUR" in reply) is finish and url in reply, (offers, reply)
            saved, = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")
            assert saved["assistant_reply"] == reply and saved["response_fulfilled"] is finish
            return
        if path == "alternate-controls" and finish:
            expected = (["browser_snapshot"] + ["browser_find"] * (2 if find_trail else 0)
                        + ["browser_click_id", "browser_read_pages"] if native_only
                        else ["browser_run_task"] * 2 + ["browser_snapshot", "browser_click_id"])
            assert reads == expected, (offers, reply)
            saved, = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")
            if blocked:
                assert saved["assistant_reply"] == reply and not saved["response_fulfilled"]
                assert "matching option" in reply and "404" not in reply, reply
                return
            assert saved["assistant_reply"] == reply and "42 EUR" in reply and "404" not in reply, reply
            assert saved["response_fulfilled"]
            return
        if path == "alternate-controls":
            assert reads == ["browser_run_task", "browser_run_task", "browser_snapshot"], (offers, reply)
            assert "example.test" in reply and "404" not in reply and "controls" in reply, reply
            saved, = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")
            assert saved["assistant_reply"] == reply and not saved["response_fulfilled"]
            inspection = saved["tool_results"][-1]
            assert inspection["tool_name"] == "inspect_retained_evidence" and inspection["status"] == "completed"
            assert inspection["output"]["windows"][0]["invocation_id"] == captures[-1]
            return
        if rejected:
            saved, = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")
            programs = [row["output"] for row in saved["tool_results"] if row["tool_name"] == "code_mode"]
            pages = [row for row in saved["tool_results"] if row["tool_name"] == "browser_run_task"]
            assert [(row["status"], row["output"]["pages"][0]["requested_url"]) for row in pages] == [
                ("failed", url + "/missing"), ("completed", url)]
            assert pages[0]["output"]["pages"][0]["status_code"] == 404
            assert pages[0]["invocation_id"] != pages[1]["invocation_id"]
            assert reads == ["browser_run_task"] * 2 and len(programs) == 1, (reads, offers, reply)
            assert programs[-1]["executed"] is False and programs[-1]["executed_calls"] == 0
            assert programs[-1]["validation_errors"][0]["reason"] == "outside_current_scope"
            assert "404" not in reply and "inspect the saved evidence" in reply, reply
            assert saved["assistant_reply"] == reply and not saved["response_fulfilled"]
            return
        if path == "limit":
            assert "research limit" in reply and "42 EUR" not in reply, reply
            saved, = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")
            assert saved["assistant_reply"] == reply and not saved["response_fulfilled"]
            return
        if path in ("unconfirmed", "blocked-control", "blocked-context", "blocked-unchanged"):
            assert reads == ["browser_run_task"]
            assert "example.test" in reply and "private reasoning" not in reply, reply
            if path == "blocked-unchanged":
                assert "unchanged" in reply and "選択が必要" in reply and "42 EUR" not in reply, reply
            elif path == "blocked-context":
                assert "検索" in reply and "選択が必要" in reply and "未入力" in reply and "42 EUR" not in reply, reply
            elif path == "blocked-control":
                assert "出発地" in reply and "empty" in reply and "42 EUR" not in reply, reply
            else:
                assert "avoid repeating" in reply, reply
            saved, = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")
            assert saved["assistant_reply"] == reply and not saved["response_fulfilled"]
            return
        assert "42 EUR" in reply and url in reply, (offers, reply)
        if path not in ("supplied", "linked", "targets"):
            assert "browser_snapshot" in offers[2 if path in {"preflight", "discovery"} else 3]
        assert "present_research_answer" in offers[-1]
        expected = ["browser_run_task"] + (["browser_read_pages"] if path == "repair" else [])
        if path == "linked":
            expected = ["browser_run_task", "browser_read_pages"]
        elif path == "targets":
            expected = ["browser_read_pages"] * 3
        elif path == "supplied":
            expected = ["browser_read_pages"]
        elif path == "discovery":
            expected = ["browser_read_pages"] + (["browser_run_task"] if finish else [])
        elif inspection_count:
            assert "browser_snapshot" in offers[3 + inspection_count + int(path == "inspect-preflight")]
            expected.append("browser_snapshot")
            if path == "inspect-preflight":
                expected.append("browser_run_task")
        elif finish and path != "preflight":
            expected.append("browser_extract_text" if path == "scope" else "browser_run_task")
        if path == "scope" and finish and "present_research_answer" not in offers[4]:
            expected.append("browser_snapshot")
        assert reads == expected
        # Scope, native calls, a possible end_turn, and publication.
        assert len(offers) <= len(expected) + 3 + int(path == "scope") + inspection_count
        turn, = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")
        if inspection_count:
            receipts = [row["output"] for row in turn["tool_results"] if row["tool_name"] == "inspect_retained_evidence"]
            assert len(receipts) == inspection_count
            assert all(row["windows"][0]["invocation_id"] == captures[0] and row["new_window_chars"] > 0
                       for row in receipts)
            assert len({row["windows"][0]["json_pointer"] for row in receipts}) == inspection_count
        if path == "scope":
            scopes = [row["output"] for row in turn["tool_results"] if row["tool_name"] == "request_tool_scope"]
            assert "browser_extract_text" in scopes[-1]["required_tool_names"]
        # The observed price survives even when a separately required step has not run.
        assert turn["response_fulfilled"] is finish and "42 EUR" in turn["assistant_reply"]
        verified, = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.research_items_verified")
        assert verified["complete_items"] == 1
