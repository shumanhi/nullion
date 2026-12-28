"""A page that was read settles the answer, also when an earlier step made the plan ask for a helper that nobody used."""
from datetime import UTC, datetime

import pytest

TABLE = "\n".join([
    "|".join(["-", "Zug", *(str(700 + n) for n in range(12))]),
    "|".join(["0", "Hafen", "8 38", "8 59", "9 14", "9 35", "9 58", "10 14", "10 35", "11 14", "11 35", "12 48", "1 50", "2 10"]),
    "|".join(["50", "Burg", "9 52", "-", "-", "10 52", "-", "-", "11 52", "-", "12 52", "2 16", "-", "-"]),
])
URL = "https://bahn.test/plan.pdf"


@pytest.mark.parametrize("question", ["Welche Züge fahren heute von Hafen nach Burg?", "今日のハーフェンからブルクへの電車は？"])
@pytest.mark.parametrize("helper_used", [False, True])
def test_a_helper_that_was_not_used_does_not_keep_the_answer_from_the_page(tmp_path, monkeypatch, question, helper_used):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "on")
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    registry, used = ToolRegistry(), []

    def tool(name, capability, schema, run, effect=ToolSideEffectClass.READ):
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 5, capability_tags=(capability,),
                                   input_schema=schema), lambda made: used.append(name) or ToolResult(
            made.invocation_id, name, "completed", run(made)))

    words = {"type": "object", "properties": {"text": {"type": "string"}}}
    # The website worker met a timetable it could not read.
    tool("browser_run_task", "web", words, lambda made: {
        "result_kind": "source_observations", "goal_status": "blocked", "failure_reason": "source_empty",
        "blocker": "No readable text", "observations": [], "page_url": URL})
    tool("terminal_exec", "local_shell", words, lambda made: {"exit_code": 0, "stdout": "pdftotext 24"}, ToolSideEffectClass.DANGEROUS_EXEC)
    tool("browser_read_pages", "web", page_read_batch_schema(), lambda made: {
        "status": "completed", "result_kind": "browser_page_collection",
        "pages": [{"status": "completed", "requested_url": URL, "page_url": URL, "read_kind": "text"}],
        "documents": [{"url": URL, "text": TABLE}]})
    steps, forms, plans, programs = [], [], [], []

    class Model:
        def create(self, **kw):
            tools = {entry["name"]: entry["input_schema"]["properties"] for entry in kw.get("tools") or ()}
            if "outcomes" in (tools.get("present_research_answer") or ()):
                forms.append(len(steps))
                assert TABLE.splitlines()[-1] in str(kw["messages"]) or "10 52" in str(kw["messages"])
                return call("present_research_answer", {"answer": "Ab Hafen 9:35, an Burg 10:52 [P1].", "outcomes": [
                    {"id": "zuege", "complete": True, "evidence": [{"page": "P1", "quote": "[2] Burg|[6] 10 52"}]}]})
            if (reply := workflow_provider_reply(kw, completion=True)) is not None:
                return reply
            steps.append(sorted(tools))
            assert len(steps) < 25
            plan = {"evidence_policy": "fresh", "research_effort": "standard", "required_outcomes": [
                {"id": "zuege", "kind": "fact", "description": "Züge von Hafen nach Burg heute"}]}
            if not used:
                if "browser_run_task" in tools:
                    return call("browser_run_task", {"text": "timetable"})
                plans.append(1)
                names = ["browser_run_task"]
                return call("request_tool_scope", {**plan, "capabilities": ["web"], "tool_names": names, "required_tool_names": names})
            if "browser_read_pages" not in used:
                if len(plans) < 2:
                    plans.append(2)
                    names = ["browser_run_task", "terminal_exec", "browser_read_pages"]
                    return call("request_tool_scope", {
                        **plan, "capabilities": ["web", "local_shell"], "tool_names": names, "required_tool_names": names})
                if helper_used and "terminal_exec" not in used:
                    return call("terminal_exec", {"text": "pdftotext -v"})
                return call("browser_read_pages", {"pages": [{"url": URL, "read_kind": "text"}]})
            if "code_mode" in tools:
                programs.append(1)
                # Each program shows other words of the page, so none of them only repeats.
                words = TABLE.replace("|", " ").split()[len(programs) * 5:][:5]
                made = call("code_mode", {"tool_names": [], "code": repr(" ".join(words))})
                made["content"][-1]["id"] = f"program-{len(programs)}"
                return made
            return {"content": [{"type": "text", "text": "Ohne Beleg."}], "stop_reason": "end_turn"}

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        reply = client.post("/api/chat", json={"text": question, "conversation_id": "web:zuege"}).json()["text"]
    assert used[0] == "browser_run_task" and used[-1] == "browser_read_pages"
    if helper_used:
        # What the helper found is part of the answer, so the writer for public pages alone does not take over.
        assert "terminal_exec" in used and not forms
        return
    # Programs that only cut the page end after five, and the whole page goes to the writer.
    assert "9:35" in reply and len(forms) == 1 and len(programs) == 5, (reply, forms, len(programs))
