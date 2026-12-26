"""What follows a failed site visit is decided once, from the receipts and the outstanding outcomes."""
from types import SimpleNamespace

import pytest

from nullion.agent_turn.prepare import _next_site_step, _only_the_failed_visit_is_open
from nullion.request_outcomes import _observed_browser_blocker_findings
from nullion.source_observation_contract import failed_sites, failed_sites_text
from nullion.tools import ToolResult


def visit(host, reason="source_failed", status="blocked", failure="site_error"):
    return ToolResult(host, "browser_run_task", "completed", {
        "result_kind": "source_observations", "report_status": status, "goal_status": status,
        "continuation": {"kind": "alternative_source", "reason": reason, "failure": failure,
                         "tool_names": ["browser_run_task"], "failed_source_url": f"https://{host}/results"}})


def turn(*results, state=None, outcomes=(("fact", "pending"),)):
    rows = {str(n): {"kind": kind, "status": status, "required": True} for n, (kind, status) in enumerate(outcomes)}
    return SimpleNamespace(results=list(results), state=state or {}, budget=object(), checkpoint=SimpleNamespace(outcomes=rows))


def step(turn, scope=None):
    return _next_site_step(turn.results, turn.state, turn.budget, scope or {})


def test_the_next_step_follows_from_the_visits():
    a, b, c = visit("a.test"), visit("b.test"), visit("c.test")
    assert step(turn()) is None
    assert step(turn(a, b)) == "try"
    assert step(turn(a, b, c)) == "stop"
    # Opening the same broken site again uses up a visit too.
    assert step(turn(a, a, a)) == "stop"


OWN_RULES = [
    ({"tool_flow_context": {"scheduled_task_run": True}}, {}), ({"is_request_recovery": True}, {}),
    ({}, {"public_source_scope": "supplied_only"})]


@pytest.mark.parametrize("state,scope", OWN_RULES)
def test_scheduled_resumed_and_supplied_reads_keep_their_own_rules(state, scope):
    assert step(turn(*[visit(f"{n}.test") for n in range(3)], state=state), scope) is None


@pytest.mark.parametrize("state,scope", [({}, {}), *OWN_RULES])
@pytest.mark.parametrize("status", ["blocked", "partial"])
@pytest.mark.parametrize("later", [None, "partial", "completed"])
def test_a_possible_submission_always_stops(state, scope, status, later):
    rows = [visit("a.test", "possibly_submitted", status)]
    if later:
        rows.append(visit("b.test", reason=None, status=later))
    current = turn(*rows, state=state)
    assert step(current, scope) == "stop"
    current.budget = None
    assert step(current, scope) == "stop"
    assert "before you try again" in next(_observed_browser_blocker_findings(rows))


@pytest.mark.parametrize("outcomes,closes", [
    ((("fact", "pending"),), True), ((("fact", "pending"), ("fact", "verified")), True),
    ((("fact", "pending"), ("fact", "pending")), False), ((("fact", "pending"), ("action", "pending")), False),
    ((("action", "pending"),), False)])
def test_other_work_keeps_the_request_open(outcomes, closes):
    assert _only_the_failed_visit_is_open(turn(visit("a.test"), outcomes=outcomes)) is closes
    read = ToolResult("r", "browser_read_pages", "completed", {})
    assert not _only_the_failed_visit_is_open(turn(visit("a.test"), read, outcomes=outcomes))


def test_a_site_that_brought_facts_did_not_fail():
    assert failed_sites([visit("a.test", status="partial")]) == ()
    assert failed_sites([visit("a.test"), visit("b.test", status="partial")]) == ()


def test_the_reply_says_what_happened_on_each_site():
    rows = [visit("a.test"), visit("b.test", failure="access_refused"), visit("a.test")]
    text = failed_sites_text(failed_sites(rows))
    assert text.count("a.test") == 1 and "error" in text and "b.test, but it refused the visit" in text
    assert next(_observed_browser_blocker_findings(rows)) == text


@pytest.mark.parametrize("address,name", [
    ("https://s.test/checkout/confirm?token=EC-7XK4419", "s.test"), ("https://s.test/cb?access_token=abc123", "s.test"),
    ("https://user:secret@s.test/pay", "s.test"), ("about:blank", "the site"), ("chrome-error://", "the site"),
    ("http://[broken", "the site"), (None, "the site")])
def test_no_address_hides_a_visit_or_shows_more_than_its_host(address, name):
    def row(reason):
        result = visit("s.test", reason)
        result.output["continuation"]["failed_source_url"] = address
        return result

    submitted = row("possibly_submitted")
    assert step(turn(submitted)) == "stop"
    text = next(_observed_browser_blocker_findings([submitted]))
    assert text.startswith(f"I tried {name}, but") and "before you try again" in text
    assert not any(secret in text for secret in ("EC-7XK4419", "abc123", "secret", "checkout"))
    # An ordinary failure at such an address uses up a visit too.
    assert [step(turn(*[row("source_failed")] * n)) for n in (1, 3)] == ["try", "stop"]


FILE_WANTED = {"tool_flow_context": {"requires_artifact_delivery": True, "required_artifact_extensions": [".pdf"]}}


@pytest.mark.parametrize("state,ending", [
    ({}, {"response_fulfilled": True}), ({}, {"response_fulfilled": False}),
    ({}, {"response_fulfilled": False, "research_fallback": True}),
    ({}, {"response_fulfilled": False, "reached_iteration_limit": True}),
    ({}, {"response_fulfilled": False, "model_timed_out": True}),
    (FILE_WANTED, {"response_fulfilled": False, "model_timed_out": True}),
    ({}, {"suspended_for_approval": True, "approval_id": "a"}),
])
def test_every_final_reply_asks_to_check_a_possible_submission_once(state, ending):
    from nullion.agent_turn.completion import _complete_agent_turn
    from nullion.tools import ToolRegistry

    def reply(text, *rows):
        return _complete_agent_turn({
            "tool_results": list(rows), "tool_registry": ToolRegistry(), "artifacts": [], "principal_id": "m",
            "conversation_id": "web:m", "user_message": "問い", **state}, final_text=text, **ending)["result"].final_text

    first, second = visit("a.test", "possibly_submitted"), visit("b.test", "possibly_submitted")
    known = failed_sites_text(failed_sites([first]))
    for text in ("答え", f"答え\n\n{known}"):
        found = reply(text, first, second)
        assert found.count("I tried a.test") == found.count("I tried b.test") == 1, found
    assert "before you try again" not in reply("答え", visit("a.test"))


def test_the_warning_keeps_the_notice_of_a_failed_model():
    from nullion.agent_turn.completion import _complete_agent_turn
    from nullion.tools import ToolRegistry

    text = "The model is unavailable."
    result = _complete_agent_turn({
        "tool_results": [visit("a.test", "possibly_submitted")], "tool_registry": ToolRegistry(), "artifacts": [],
        "principal_id": "m", "conversation_id": "web:m", "user_message": "問い"}, final_text=text,
        response_fulfilled=False, model_response_failed=True, completion_failure_reply=text)["result"]
    assert result.response_presentation["model_response_failure_notice"]
    assert "before you try again" in result.final_text
