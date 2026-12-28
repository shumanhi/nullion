"""Once the goals stand, the planning form no longer asks what only the first plan decides."""
import json
from copy import deepcopy
from types import SimpleNamespace

import pytest

from nullion.agent_turn.prepare import _without_first_plan
from nullion.retained_work_context import INSPECT_TOOL
from nullion.tools import ToolResult

STAYS = {"capabilities", "tool_names", "required_tool_names", "required_outcomes", "outcome_updates", "artifact_extensions",
         "site_values", "tracking_mode", "browser_action_confirmation", "research_effort",
         # The newest plan decides these, for example when a second plan picks the screenshot, the calendar or a linked file.
         "browser_capture_extent", "browser_capture_request_evidence", "direct_read_complete_request", "linked_artifact_source"}


def form():
    from nullion.turn_context_policy import _SCOPE_REQUEST_TOOL_SPEC

    schema = deepcopy(_SCOPE_REQUEST_TOOL_SPEC.input_schema)
    schema["required"] = [*schema["required"], "backup_public_pages", "named_site_search_pages"]
    return {"name": "request_tool_scope", "description": "x", "input_schema": schema}


def fields(*, capabilities=("web",), goals=("Preis",), step=3, job=False, inspect=True, sent=(), status="completed"):
    turn = SimpleNamespace(
        iterations=step, results=[ToolResult("plan", "request_tool_scope", status, {"capabilities": list(capabilities)})],
        checkpoint=SimpleNamespace(outcomes={goal: {"id": goal} for goal in goals}),
        state={"tool_flow_context": {"scheduled_task_run": True}} if job else {},
        budget=SimpleNamespace(request_start=SimpleNamespace(tools={name: {} for name in sent})))
    before = form()
    tools = [before, *([{"name": INSPECT_TOOL}] if inspect else [])]
    after = _without_first_plan(turn, tools)[0]
    assert before == form(), "the shared form must stay as it is"
    schema = after["input_schema"]
    assert set(schema["required"]) <= set(schema["properties"]) and STAYS <= set(schema["properties"])
    return set(schema["properties"])


FULL = set(form()["input_schema"]["properties"])


@pytest.mark.parametrize("goal", ["Preis der Fähre", "フェリーの料金"])
def test_a_chat_gets_the_short_form_after_its_plan(goal):
    short = fields(goals=(goal,), inspect=False)
    assert {"initial_public_search", "table_delivery", "reason"} <= FULL - short


@pytest.mark.parametrize("without_a_plan", [{"step": 1}, {"goals": ()}, {"status": "failed"}])
def test_the_first_plan_keeps_the_whole_form(without_a_plan):
    assert fields(**without_a_plan) == FULL


def test_a_plan_that_reaches_the_web_later_still_starts_its_lookups():
    assert {"initial_public_search", "backup_public_pages", "listing_snapshot"} <= fields(capabilities=("connector",))


def test_a_job_changes_its_form_only_together_with_the_other_tools():
    assert fields(job=True, inspect=False) == FULL
    short = fields(job=True)
    assert short < FULL
    # A step that doesn't offer the saved results again must not bring the long form back.
    assert fields(job=True, inspect=False, sent=(INSPECT_TOOL,)) == short


def test_a_web_plan_gets_a_shorter_form():
    whole, properties = form(), fields()
    short = {name: field for name, field in whole["input_schema"]["properties"].items() if name in properties}
    assert len(json.dumps(short)) < 0.9 * len(json.dumps(whole["input_schema"]["properties"]))
