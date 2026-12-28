"""What a blocked site visit read can still answer the request, but the visit itself never counts as done."""
from types import SimpleNamespace

import pytest

from nullion.agent_turn.execution import _keep_pages_of_blocked_visit
from nullion.page_answer import PageEvidence
from nullion.request_outcomes import eligible_public_source_receipt
from nullion.source_observation_contract import pages_of_blocked_visit
from nullion.tools import ToolResult

LIST, MOTEL = "https://hotels.example/search?from=2027-01-09", "https://hotels.example/motel?from=2027-01-09"


def _page(source_id, url, text, **more):
    return {"record_kind": "captured_page_document", "source_id": source_id, "source_url": url, "title": "Hotels",
            "captured_at": 100.0 + source_id, "main_document_text": text, "visible_text_verified": True, "controls": [], **more}


def _visit(**more):
    """The visit has findings of its own as well as pages, as in the hotel question."""
    return ToolResult("visit", "browser_run_task", "completed", {
        "result_kind": "source_observations", "goal_status": "blocked", "report_status": "blocked", "page_url": LIST,
        "observations": [{"label": "Dates", "value": "Jan 9", "quote": "Jan 9", "evidence_kind": "source_blocker",
                          "source_id": 2, "source_url": LIST}],
        "captured_documents": [_page(0, LIST, "Loading"), _page(1, MOTEL, "Motel am Fluss\n92 $ for Jan 9 to 10"),
                               _page(2, LIST, "No exact matches")],
        "continuation": {"kind": "alternative_source", "tool_names": ["browser_run_task"]}, **more})


def _batch(kind="fact", **state):
    return SimpleNamespace(results=[], state={"workflow_checkpoint": SimpleNamespace(outcomes={"o": {"kind": kind}}), **state})


def test_the_pages_reach_the_writer_and_the_visit_stays_blocked():
    visit, batch = _visit(), _batch(iterations=2)
    _keep_pages_of_blocked_visit(batch, SimpleNamespace(result=visit, guarded_result=None))
    results = [*batch.results, visit]
    pages = PageEvidence(results).pages
    assert {page.url: page.parts[0][1] for page in pages} == {LIST: "No exact matches", MOTEL: "Motel am Fluss\n92 $ for Jan 9 to 10"}
    assert {page.invocation_id for page in pages} == {batch.results[0].invocation_id} == set(batch.state["invocation_metadata"])
    # The visit is still the last step, unchanged, and no evidence.
    assert results[-1] is visit and visit.output["goal_status"] == "blocked" and not eligible_public_source_receipt(visit)


@pytest.mark.parametrize("more", [
    {"terminal_user_action_required": True}, {"requires_user_choice": True}, {"goal_status": "partial"},
    {"continuation": {"reason": "possibly_submitted", "failure": "site_error"}},
    {"continuation": {"reason": "source_failed", "failure": "access_refused"}},
    {"may_have_submitted": True},
    {"captured_documents": []}, {"captured_documents": [_page(0, LIST, "x", visible_text_verified=False)]},
    # The page that is open asks for a password.
    {"captured_documents": [_page(0, LIST, "Hotels"), _page(1, MOTEL, "?", controls=[{"secret": True, "visible": True}])]},
])
def test_a_visit_that_needs_the_user_or_was_not_blocked_brings_no_pages(more):
    assert pages_of_blocked_visit(_visit(**more), "pages") is None


def test_a_page_that_shows_the_error_of_the_site_is_left_out():
    pages = pages_of_blocked_visit(_visit(continuation={"reason": "source_failed", "failure": "site_error"}), "pages")
    assert [page["url"] for page in pages.output["documents"]] == [LIST, MOTEL]
    assert pages.output["documents"][0]["text"] == "Loading"


def test_a_sign_in_page_on_the_way_is_left_out_and_a_press_left_to_the_person_is_no_reason():
    documents = [_page(0, LIST, "Hotels"), _page(1, MOTEL, "Sign in", controls=[{"secret": True, "visible": True}]), _page(2, LIST, "Two hotels")]
    pages = pages_of_blocked_visit(_visit(captured_documents=documents, press_left_to_person={"controls": ["Book"]}), "pages")
    assert [page["text"] for page in pages.output["documents"]] == ["Two hotels"]


def test_a_visit_that_stopped_on_the_way_may_have_submitted_something():
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence as Captures

    assert Captures("operator", BrowserPolicy()).findings_so_far(elapsed=1, steps=1)["may_have_submitted"] is True


@pytest.mark.parametrize("batch", [_batch("action"), _batch(code_mode_active=True)])
def test_an_action_and_a_program_get_no_pages(batch):
    _keep_pages_of_blocked_visit(batch, SimpleNamespace(result=_visit(), guarded_result=None))
    assert batch.results == []


def test_a_chat_keeps_where_the_pages_are_but_not_their_text():
    """A page can be from an account of the user, and the text of a visit was never kept."""
    from nullion.chat_operator import _compact_tool_output_for_context
    from nullion.web_app import _compact_web_tool_output_for_context

    pages = pages_of_blocked_visit(_visit(), "pages")
    for keep in (_compact_tool_output_for_context, _compact_web_tool_output_for_context):
        kept = keep(pages.tool_name, pages.output)
        assert "Motel am Fluss" not in str(kept) and [page["page_url"] for page in kept["pages"]] == [MOTEL, LIST]
    assert "Motel am Fluss" in str(pages.output)
    ordinary = {key: value for key, value in pages.output.items() if key != "read_during"}
    assert "Motel am Fluss" in str(_compact_tool_output_for_context("browser_read_pages", ordinary))
