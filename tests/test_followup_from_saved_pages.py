"""A follow-up that only uses saved pages is written like a new question: what isn't proven is marked, never dropped."""
from dataclasses import replace

import pytest

from nullion.agent_turn.request import _ModelPrompt, _ModelRequest, _PreparedModel, _SourceContext, _WriterPlan
from nullion.agent_turn.writer import _plan_writer
from nullion.request_outcomes import _refused_by
from nullion.research_budget import ResearchBudget
from nullion.tools import ToolRegistry, ToolResult
from nullion.workflow_recovery import WorkflowCheckpoint

URL = "https://trains.test/fahrplan.pdf"


def plan(policy, kinds, capabilities=("web",), whole=False):
    page = ToolResult("continuation:before:1", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "pages": [{"page_url": URL, "status": "completed", "read_kind": "text"}],
        "documents": [{"url": URL, "text": "3806 | 3 47 | 5 18", "links": [], "atomic_text_capture": True, "truncated": False}],
    }, response_requirements={"_retained_observation": policy != "fresh"})
    scope = {"evidence_policy": policy, "capabilities": list(capabilities), "selected_tool_names": []}
    checkpoint = WorkflowCheckpoint("w", "c", "g", outcomes={f"g{n}": {"id": f"g{n}", "kind": kind, "description": "Schnellster Zug", "required": True,
                                                        "status": "pending", "evidence": []} for n, kind in enumerate(kinds)})
    turn = _ModelRequest({"tool_results": [page], "tool_registry": ToolRegistry(), "workflow_checkpoint": checkpoint,
                          "user_message": "Und welcher ist am schnellsten?"}, ResearchBudget(source_names={"browser_read_pages"}), None, {}, [], 2, 8)
    prepared = _PreparedModel(turn, _SourceContext(registry=turn.registry, scope=scope), _ModelPrompt(), _WriterPlan(), None)
    _plan_writer(prepared)
    return prepared if whole else prepared.writer


@pytest.mark.parametrize("kinds", [("fact",), ("computation",), ("fact", "computation")])
@pytest.mark.parametrize("policy", ["fresh", "mixed", "retained"])
def test_saved_and_new_pages_have_the_same_writer(policy, kinds):
    assert plan(policy, kinds).prose_pages


@pytest.mark.parametrize("kinds", [("action",), ("artifact",), ("fact", "action")])
def test_an_action_or_a_file_is_not_written_as_an_answer(kinds):
    assert not plan("retained", kinds).prose_pages


def test_other_sources_keep_their_own_way():
    assert not plan("retained", ("fact",), ("web", "connector")).prose_pages


def test_a_refused_proof_names_the_check_and_not_the_message():
    def check():
        raise ValueError("Kontostand 1234")

    try:
        check()
    except ValueError as error:
        reason = _refused_by(error)
    assert reason.startswith("ValueError:check:") and "1234" not in reason


def test_the_writer_learns_what_an_own_tracker_last_found():
    """It writes from the pages and does not see the conversation, but it keeps the system rows, where this line stands."""
    from nullion.agent_turn.request import _ModelAttempt, _ModelProvider
    from nullion.agent_turn.writer import _index_research_evidence

    line = '{"kind": "live tracker", "last check": "the condition was not met"}'
    options = {"system": "", "tools": [], "messages": [
        {"role": "system", "content": [{"type": "text", "text": line}]}, {"role": "user", "content": [{"type": "text", "text": "Tickets?"}]}]}
    prepared = replace(plan("fresh", ("fact",), whole=True), provider=_ModelProvider())
    _index_research_evidence(prepared, _ModelAttempt(options=options, phase="final_answer"), options, "final_answer")
    texts = [block["text"] for message in options["messages"] for block in message["content"] if block["type"] == "text"]
    assert len(texts) > 2 and any("3806" in text for text in texts) and line in texts
