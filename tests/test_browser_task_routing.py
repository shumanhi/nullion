"""Where a browser task goes is decided from the plan and from where its address came from."""
from types import SimpleNamespace

import pytest

from nullion.agent_turn.execution import _browser_invocation
from nullion.plugins.browser_plugin.browser_reads import opened_page_url
from nullion.tools import ToolResult

GIVEN, FOUND, CHOSEN = "https://given.example/tisch", "https://found.example/tisch", "https://chosen.example/tisch"


def search():
    return ToolResult("s", "web_search", "completed", {"result_kind": "public_search_results", "query": "席", "provider": "fixture",
        "results": [{"title": "席", "url": FOUND, "snippet": "空席"}]})


def read(url, status="completed"):
    return ToolResult("r", "browser_read_pages", status, {"result_kind": "browser_page_collection",
        "pages": [{"requested_url": url, "page_url": url, "status": status}]})


def route(results=(), *, call_id="b", **arguments):
    """The arguments and the typed context that the browser tool receives."""
    batch = SimpleNamespace(results=list(results), state={"user_message": f"席を探して {GIVEN}"}, user_message="", store=None,
        conversation_id="c", registry=SimpleNamespace(turn_tool_scope_decision=SimpleNamespace(required_tool_names=("browser_run_task",))))
    context = {"requested_artifact_extensions": []}
    call = SimpleNamespace(name="browser_run_task", arguments=arguments, spec=None, call_id=call_id)
    return _browser_invocation(batch, call, None, context, dict(arguments)), context


@pytest.mark.parametrize("mode", ["native_controls", "adaptive_interaction"])
@pytest.mark.parametrize("url,results,planned", [
    (GIVEN, (), "supplied"), (CHOSEN, (), "when_read"), (FOUND, (search(),), "supplied"),
    (CHOSEN, (search(),), None),  # After a search, an address that it did not find is no entry.
])
def test_a_plan_with_several_steps_goes_to_the_worker_only_from_a_known_address(mode, url, results, planned):
    arguments, context = route(results, url=url, execution_kind=mode, max_steps=6, ready_text="席", interaction_reason="日付")
    assert context.get("_planned_browser_steps") == planned
    assert (context.get("_grounded_browser_interaction_url") == url) == (planned == "supplied")
    if planned:
        assert arguments["execution_kind"] == "adaptive_interaction" and arguments["interaction_reason"] == "日付"
        assert ("ready_text" in arguments) == (mode == "adaptive_interaction")
    else:
        assert arguments["execution_kind"] == mode


def test_only_a_visit_that_an_answer_waits_for_has_a_shorter_limit():
    from nullion.agent_turn.discovery import SITE_WORKER, SITE_WORKER_SECONDS

    limits = [route(call_id=name, url=GIVEN, execution_kind="adaptive_interaction", max_steps=6)[1].get("_browser_task_seconds")
              for name in (f"{SITE_WORKER}opened-1", "b")]
    assert limits == [SITE_WORKER_SECONDS, None]


@pytest.mark.parametrize("steps", [None, 1, True, "6"])
def test_one_step_or_no_plan_stays_with_the_page_controls(steps):
    arguments, context = route(url=GIVEN, execution_kind="native_controls", **({} if steps is None else {"max_steps": steps}))
    assert arguments["execution_kind"] == "native_controls" and "_planned_browser_steps" not in context


@pytest.mark.parametrize("results,mode", [
    ((search(),), "native_controls"), ((search(), read(FOUND)), "adaptive_interaction"),
    ((search(), read(CHOSEN)), "native_controls")])
def test_a_found_page_is_opened_before_the_worker_takes_it(results, mode):
    arguments, _ = route(results, url=FOUND, execution_kind="adaptive_interaction", interaction_reason="日付")
    assert arguments["execution_kind"] == mode


def test_a_failed_read_still_counts_as_an_attempt_and_other_pages_do_not():
    assert opened_page_url(FOUND, results=[read(FOUND, "failed")])
    assert not opened_page_url(FOUND, results=[search(), read(CHOSEN)])
