"""A question that makes no progress, or uses too much, ends with one honest answer."""

import pytest
from hypothesis import given, strategies as st

from nullion import research_budget
from nullion.agent_turn.policy import _goal_refusals, _scope_request_stalled
from nullion.research_budget import QUESTION_LIMITS, ResearchBudget, prepare_model_request
from nullion.response_sanitizer import BROKEN_REPLY, holds_written_tool_call, sanitize_user_visible_reply
from nullion.tools import ToolResult


def _goal(status="pending", description="Horaires", evidence=()):
    return {"outcomes": [{"id": "g", "status": status, "description": description, "evidence": list(evidence)}]}


def _scope(**output):
    return ToolResult("scope", "request_tool_scope", "completed", output)


PLAN = dict(capabilities=["web"], available_tools=["browser_read_pages"], request_outcomes=_goal())


@pytest.mark.parametrize("status", ["completed", "failed"])
def test_a_second_request_without_news_stops_whether_or_not_the_last_step_failed(status):
    step = ToolResult("step", "browser_run_task", status, {})
    reworded = _scope(scope_changed=False, request_outcomes=_goal(description="営業時間"))
    assert not _scope_request_stalled([_scope(**PLAN), step, reworded])
    assert _scope_request_stalled([_scope(**PLAN), step, reworded, _scope(**PLAN)])
    assert not _scope_request_stalled([_scope(**PLAN), step, reworded, _scope(**PLAN), step])


@pytest.mark.parametrize("news", [
    {"available_tools": ["browser_read_pages", "weather_forecast"]},
    {"request_outcomes": _goal(status="verified")},
    {"request_outcomes": _goal(evidence=[{"value": "9"}])},
    {"initial_public_search": ["museo"]},
])
def test_a_request_that_adds_something_continues(news):
    step = ToolResult("step", "browser_read_pages", "failed", {})
    assert not _scope_request_stalled([_scope(**PLAN), step, _scope(**PLAN), _scope(**{**PLAN, **news})])


def test_a_changed_plan_is_not_a_repeat():
    step = ToolResult("step", "browser_read_pages", "completed", {})
    def plan(**itemized):
        return _scope(**{**PLAN, "request_outcomes": {"outcomes": [{**_goal()["outcomes"][0], "itemized": itemized}]}})
    other = _scope(**{**PLAN, "available_tools": ["weather_forecast"]})
    rejected = _scope(**PLAN, outcome_validation_error="項目が無効です")
    assert not _scope_request_stalled([plan(minimum=3), plan(minimum=5)])
    assert not _scope_request_stalled([_scope(**PLAN), step, other, _scope(**PLAN)])
    assert not _scope_request_stalled([_scope(**PLAN), rejected, _scope(**PLAN)])
    assert _scope_request_stalled([_scope(**PLAN), rejected, _scope(**PLAN), _scope(**PLAN)])
    # Switching back and forth without using either choice is still a circle.
    assert _scope_request_stalled([_scope(**PLAN), other, _scope(**PLAN)])


@pytest.mark.parametrize("unfinished", ["production", "required_action"])
def test_past_a_limit_an_unfinished_file_or_action_keeps_its_tools(unfinished):
    budget = ResearchBudget()
    budget.activate()
    _spend(budget, "calls")
    for _ in range(3):
        request = {"tools": [{"name": "file_write"}], "timeout": 60}
        prepare_model_request(request, budget, protect_answer=True, **{unfinished: True})
        assert request["tools"] == [{"name": "file_write"}] and not budget.exhausted_writer()
    for _ in range(5):
        prepare_model_request(dict(request), budget, protect_answer=True, **{unfinished: True})
    assert budget.exhausted_writer()


def _spend(budget, key, share=1.0):
    amount = QUESTION_LIMITS[key] * share
    if key == "calls":
        for _ in range(int(amount)):
            budget.record_stage("review", 0, 0)
    else:
        budget.record_stage("review", amount if key == "seconds" else 0, amount if key == "tokens" else 0)


@pytest.mark.parametrize("key", list(QUESTION_LIMITS))
@pytest.mark.parametrize("active", [True, False])
def test_past_a_limit_only_the_final_answer_is_left(key, active):
    budget = ResearchBudget()
    if active:
        budget.activate()
    _spend(budget, key, .5)
    assert not budget.writing()
    _spend(budget, key)
    assert budget.writing() and budget.reason == "question_limit" and not budget.exhausted_writer()
    request = {"tools": [{"name": "anything"}], "timeout": 60}
    attempt = prepare_model_request(request, budget, protect_answer=True)
    assert attempt.phase == "final_answer" and request["tools"] == [] and request["timeout"] > 5
    prepare_model_request(dict(request), budget, protect_answer=True)
    assert budget.exhausted_writer()


def test_page_visits_scheduled_jobs_and_larger_requests_are_not_cut():
    visit = ResearchBudget()
    visit.record_stage("reading", 3000)
    job = ResearchBudget(scheduled=True)
    _spend(job, "tokens", 4)
    larger = ResearchBudget(effort="extended")
    _spend(larger, "tokens", 1.5)
    assert not any(budget.past_question_limit() for budget in (visit, job, larger))


def test_the_browsers_own_model_calls_are_recorded_but_stop_nothing():
    from nullion.research_budget import count_browser_model_call, current_budget, research_context
    import time

    with research_context():
        budget = current_budget()
        limit = int(budget.question_limits()["tokens"])
        count_browser_model_call(time.monotonic() - 600, {"usage": {"total_tokens": limit * 2}})
        count_browser_model_call(time.monotonic(), None)
        assert budget.spent == {"calls": 0, "tokens": 0, "seconds": 0} and not budget.past_question_limit()
        stage = budget.stage_usage()["browser_model"]
        assert stage["calls"] == 2 and stage["tokens"] == limit * 2
    count_browser_model_call(time.monotonic(), None)  # A tool outside a request has nothing to count in.


def test_a_task_that_only_used_the_browser_records_its_model_calls():
    import time
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.research_budget import count_browser_model_call
    from nullion.runtime_store import RuntimeStore
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    def browse(call):
        count_browser_model_call(time.monotonic(), {"usage": {"total_tokens": 900}})
        return ToolResult(call.invocation_id, call.tool_name, "completed", {"done": True}, None)

    registry, store, asked = ToolRegistry(), RuntimeStore(), []
    registry.register(ToolSpec("made_up_browser", "Use a page", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5), browse)

    class Client:
        def create(self, **request):
            asked.append(request)
            if len(asked) == 1:
                return {"stop_reason": "tool_use", "content": [
                    {"type": "tool_use", "id": "b", "name": "made_up_browser", "input": {}}]}
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Fatto."}]}

    AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="telegram:1", principal_id="telegram_chat", user_message="Apri la pagina", conversation_history=[],
        tool_registry=registry, policy_store=store, approval_store=store)
    rows = store.list_recent_conversation_events("telegram:1", event_type="conversation.research_budget")
    assert [row["stages"]["browser_model"]["tokens"] for row in rows] == [900]
    assert not rows[0]["usage"]  # Research never started.


LEAK = 'I will look.to=functions.browser_read_pages 天天\n{"urls":["https://example.com"]}'


@pytest.mark.parametrize("results", [[], [ToolResult("r", "browser_run_task", "failed", {"reason": "x"})]])
def test_a_written_tool_call_never_reaches_the_person(results):
    assert sanitize_user_visible_reply(user_message="剪头发", reply=LEAK, tool_results=results) == BROKEN_REPLY


@pytest.mark.parametrize("reply", [
    "大发 是一个中文词。六和彩是香港的彩票。", "Set `to=functions.search` in the header.",
    "```\n<|channel|>final to=functions.search\n```", "Send the mail to=ana@example.com", "Der Termin ist um 18 Uhr.",
    "use <|message|> as a separator", "to=functions.get_weather is the syntax",
    '```\nto=functions.search {"q": "x"}'])
def test_code_and_other_languages_are_left_alone(reply):
    assert not holds_written_tool_call(reply)


def _run(replies, registry=None, message="Prenota un taglio", **turn):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry

    asked = []

    class Client:
        def create(self, **request):
            asked.append(request)
            reply = replies[min(len(asked), len(replies)) - 1]
            texts = (reply,) if isinstance(reply, str) else reply if isinstance(reply, tuple) else ()
            content = [{"type": "text", "text": text} for text in texts] or [reply]
            return {"stop_reason": "end_turn" if texts else "tool_use", "content": content}

    result = AgentOrchestrator(model_client=Client()).run_turn(
        conversation_id="telegram:1", principal_id="telegram_chat", user_message=message, conversation_history=[],
        tool_registry=registry or ToolRegistry(), policy_store=None, approval_store=None, **turn)
    return result, asked


def test_finished_lines_before_a_written_tool_call_are_kept():
    reply = sanitize_user_visible_reply(user_message="?", reply="Aperto fino alle 18.\n\n" + LEAK)
    assert reply.startswith("Aperto fino alle 18.") and "to=functions" not in reply and "天天" not in reply
    assert reply != "Aperto fino alle 18."
    assert holds_written_tool_call('<|start|>assistant<|channel|>commentary')


def test_a_broken_reply_is_asked_for_once_more():
    result, asked = _run([LEAK, "Non ho trovato orari liberi."])
    assert result.final_text == "Non ho trovato orari liberi." and len(asked) == 2
    assert "to=functions" not in str(asked[1]["messages"])


def test_a_reply_that_stays_broken_ends_honestly():
    result, asked = _run([LEAK])
    assert result.final_text == BROKEN_REPLY and result.response_fulfilled is False and len(asked) == 2


@pytest.mark.parametrize("parts", [("Aperto fino alle 18.", LEAK), (LEAK, "Aperto fino alle 18.")])
def test_a_healthy_part_beside_a_broken_one_is_kept(parts):
    result, asked = _run([parts])
    assert len(asked) == 2 and result.response_fulfilled is False
    assert result.final_text.startswith("Aperto fino alle 18.") and result.final_text != "Aperto fino alle 18."
    assert "to=functions" not in result.final_text and "天天" not in result.final_text


def test_a_model_that_only_asks_for_tools_is_corrected_once_then_answers():
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence

    registry = ToolRegistry()
    registry.register(
        ToolSpec("browser_read_pages", "Read pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                 capability_tags=("web",)),
        lambda call: ToolResult(call.invocation_id, call.tool_name, "failed", {"reason": "source_empty"}, "empty"))
    ask = {"type": "tool_use", "id": "scope", "name": "request_tool_scope", "input": {
        "capabilities": ["web"], "tool_names": ["browser_read_pages"], "evidence_policy": "fresh", "reason": "x"}}
    result, asked = _run([ask] * 40, ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence()))
    print("CALLS", len(asked), repr(result.final_text), [len(a.get("tools") or ()) for a in asked])
    assert len(asked) <= 6
    assert result.final_text and "to=functions" not in result.final_text


def test_a_resumed_question_keeps_its_total_and_an_approved_extension_raises_it():
    budget = ResearchBudget()
    budget.activate()
    _spend(budget, "tokens", .7)
    resumed = ResearchBudget()
    resumed.restore(budget.usage())
    assert not resumed.past_question_limit()
    _spend(resumed, "tokens", .35)
    assert resumed.past_question_limit()
    resumed.approved_limits = {"model_calls": 32, "native_calls": 96}
    assert not resumed.past_question_limit()


def test_refused_proof_counts_per_goal_across_reads_and_until_the_goal_is_proven():
    read = ToolResult("r", "list_crons", "completed", {})
    def refused(goal, error):
        return _scope(outcome_validation_errors=[{"id": goal, "error": error}])
    tries = [refused("g", "項目"), read, refused("other", "x"), refused("g", "autre"), read, refused("g", "三")]
    assert _goal_refusals(tries) == {"g": 3, "other": 1}
    assert _goal_refusals([*tries, _scope(request_outcomes=_goal(status="verified"))]) == {"other": 1}
    assert _goal_refusals([read]) == {}


# Property: the count is the refusals since the goal was last proved, whatever else ran in between.
@given(st.lists(st.sampled_from(["refused", "other", "read", "proved"]), max_size=25))
def test_refused_proof_count_matches_a_simple_model(steps):
    rows = {"refused": _scope(outcome_validation_errors=[{"id": "g", "error": "誤"}]),
            "other": _scope(outcome_validation_errors=[{"id": "h", "error": "x"}]),
            "read": ToolResult("r", "list_crons", "completed", {}),
            "proved": _scope(request_outcomes=_goal(status="verified"))}
    expected = 0
    for step in steps:
        expected = 0 if step == "proved" else expected + (step == "refused")
    assert _goal_refusals([rows[step] for step in steps]).get("g", 0) == expected


@pytest.mark.parametrize("other,lookup_refusals,stops", [
    ({"kind": "fact", "status": "pending"}, 0, False), ({"kind": "fact", "status": "pending"}, 1, False),
    ({"kind": "fact", "status": "pending"}, 2, True), ({"kind": "fact", "status": "verified"}, 0, True),
    ({"kind": "action", "status": "pending"}, 0, True)])
def test_refused_proof_for_a_change_never_ends_a_lookup_that_is_still_open(other, lookup_refusals, stops):
    from types import SimpleNamespace

    from nullion.agent_turn.model_step import _stop_refused_proof
    from nullion.tools import create_core_tool_registry, register_cron_tools

    registry = create_core_tool_registry()
    register_cron_tools(registry)
    changed = ToolResult("t", "toggle_cron", "completed", {"results": [{"id": "a"}], "updated_count": 1,
        "action_receipt": {"type": "action_receipt", "action": "updated", "object_type": "cron", "summary": "x"}})
    refusal = _scope(outcome_validation_errors=[{"id": "g", "error": "誤"}])
    missed = _scope(outcome_validation_errors=[{"id": "h", "error": "manque"}])
    budget = ResearchBudget()
    outcomes = {"g": {"kind": "action", "status": "pending", "required": True}, "h": {**other, "required": True}}
    turn = SimpleNamespace(results=[changed, refusal, refusal, *[missed] * lookup_refusals], budget=budget, scope_correction=False, state={
        "messages": [], "tool_registry": registry, "workflow_checkpoint": SimpleNamespace(outcomes=outcomes)})
    assert _stop_refused_proof(turn) is stops
    assert (budget.writing_started is not None) is stops
    assert ("refused_proof_warned" in turn.state) is not stops


@pytest.mark.parametrize("kind,refusals,stops", [
    ("fact", 3, False), ("fact", 4, True), ("action", 2, False), ("action", 3, True)])
def test_a_lookup_gets_one_more_try_than_an_action_before_anything_changed(kind, refusals, stops):
    from types import SimpleNamespace

    from nullion.agent_turn.model_step import _stop_refused_proof

    refusal = _scope(outcome_validation_errors=[{"id": "g", "error": "誤"}])
    turn = SimpleNamespace(results=[refusal] * refusals, budget=ResearchBudget(), scope_correction=False, state={
        "messages": [], "workflow_checkpoint": SimpleNamespace(
            outcomes={"g": {"kind": kind, "status": "pending", "required": True}})})
    assert _stop_refused_proof(turn) is stops


def test_a_goal_finally_recorded_as_blocked_no_longer_ends_research():
    from types import SimpleNamespace

    from nullion.agent_turn.model_step import _stop_refused_proof

    refusal = _scope(outcome_validation_errors=[{"id": "g", "error": "誤"}])
    turn = SimpleNamespace(results=[refusal] * 5, budget=ResearchBudget(), scope_correction=False, state={
        "messages": [], "refused_proof_warned": "g", "workflow_checkpoint": SimpleNamespace(
            outcomes={"g": {"kind": "action", "status": "blocked", "required": True}})})
    assert not _stop_refused_proof(turn)


def test_a_request_without_research_gets_the_same_limit_and_both_say_what_was_done():
    focused, small, research = ResearchBudget(effort="focused"), ResearchBudget(), ResearchBudget(model_calls=1)
    for budget in (focused, small, research):
        assert budget.question_limits() == QUESTION_LIMITS
        budget.activate()
        budget.record_stage("review", 0, 700_000)
        request = {"tools": [], "timeout": 60}
        prepare_model_request(request, budget, protect_answer=True)
        assert "stopped early" in request["system"] and "really did or changed" in request["system"]


@pytest.mark.parametrize("effort", ["focused", "standard", "extended"])
def test_a_scheduled_job_keeps_its_own_level_whatever_a_question_may_use(effort):
    question, job = ResearchBudget(effort=effort), ResearchBudget(effort=effort, scheduled=True)
    for budget in (question, job):
        for _ in range(60):
            budget.record_stage("review", 30, 50_000)
    assert question.past_question_limit() and not job.past_question_limit()


def test_continue_allows_one_more_portion_from_what_was_used():
    from nullion.research_budget import approved_research_usage, suspended_research_usage

    for effort, scale in (("standard", 1), ("extended", 2)):
        budget = ResearchBudget(effort=effort)
        budget.activate()
        _spend(budget, "tokens", 1.3 * scale)
        for _ in range(2):
            assert budget.past_question_limit()
            pause = {"limits": budget.limits(), "portion": budget.portion()}
            before = budget.limits()
            usage = approved_research_usage(budget.usage(), pause, 1)
            budget = ResearchBudget()
            budget.restore(suspended_research_usage(usage))
            assert budget.limits()["model_calls"] == before["model_calls"] + pause["portion"]["model_calls"]
            _spend(budget, "tokens", .9 * scale)
            assert not budget.past_question_limit()
            _spend(budget, "tokens", .2 * scale)


@pytest.mark.parametrize("reason,offered", [
    ("question_limit", True), ("proof_refused", False), ("scope_selection_stalled", False), (None, False)])
def test_only_a_reached_limit_offers_continue(monkeypatch, reason, offered):
    from nullion import research_budget

    monkeypatch.setattr(research_budget, "capture_research_scope", lambda registry: {"allowed_tools": ["set_reminder"]})
    budget = ResearchBudget()
    budget.activate()
    if reason:
        budget.finish_research(reason)
    open_goal = {"g": {"kind": "action", "description": "Météo", "required": True, "status": "pending"}}
    offer = research_budget.research_pause(budget, outcomes=open_goal, results=(), registry=None)
    assert bool(offer) is offered
    done = {"g": {**open_goal["g"], "status": "blocked"}}
    assert research_budget.research_pause(budget, outcomes=done, results=(), registry=None) is None


@pytest.mark.parametrize("allowed", [True, False])
def test_continue_gives_personal_tools_back_only_where_the_chat_had_them(allowed):
    from types import SimpleNamespace

    from nullion.agent_turn_limits import _with_personal_tools
    from nullion.conversation_history_tools import with_conversation_history_tool
    from nullion.research_budget import capture_research_scope
    from nullion.tools import ToolRegistry

    runtime, turn = SimpleNamespace(store=object()), SimpleNamespace(conversation_id="slack:1", message="/chat Météo")
    before = with_conversation_history_tool(ToolRegistry(), runtime=runtime, conversation_id="slack:1",
                                            personal_data_allowed=allowed)
    scope = capture_research_scope(before)
    plain = ToolRegistry()
    after = _with_personal_tools(plain, runtime, turn, scope)
    assert (after is not plain) is allowed
    assert _with_personal_tools(plain, runtime, turn, {}) is plain, "An older card has no record of it"


def _limit_card(requested_by="telegram:100001", **research):
    from nullion.agent_turn_limits import AGENT_TURN_LIMIT_EXTENSION_ACTION, AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND
    from nullion.approvals import create_approval_request

    return create_approval_request(requested_by=requested_by, action=AGENT_TURN_LIMIT_EXTENSION_ACTION,
        resource=requested_by, request_kind=AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND, context={"research_budget": {
            "reason": "question_limit", "limits": {"model_calls": 16, "native_calls": 48},
            "remaining": ["Reste"], **research}})


def test_the_limit_card_goes_only_to_the_person_who_asked(monkeypatch):
    from types import SimpleNamespace

    from nullion import workspace_notifications
    from nullion.runtime_store import RuntimeStore

    def others(workspace_id, *, settings):
        raise AssertionError("Nobody else may be asked")

    monkeypatch.setattr(workspace_notifications, "messaging_delivery_targets_for_workspace", others)
    runtime = SimpleNamespace(store=RuntimeStore())
    card = _limit_card(answer="Privé")
    runtime.store.add_approval_request(card)
    assert workspace_notifications.broadcast_approval_request(runtime, card, settings=SimpleNamespace()) == ()


def test_a_members_limit_card_is_theirs_and_the_admins_is_not_hidden(monkeypatch):
    from nullion import users
    from nullion.member_approvals import is_member_limit_card

    monkeypatch.setattr(users, "member_principal", lambda who: "user:ana" if who == "telegram:2" else None)
    assert is_member_limit_card(_limit_card("telegram:2"))
    assert not is_member_limit_card(_limit_card("telegram:1"))


@pytest.mark.parametrize("answer", ["Réponse", "Ligne\n" * 900, None])
def test_the_card_and_stop_both_warn_about_a_possible_submission(answer):
    from types import SimpleNamespace

    from nullion.agent_turn.completion import _TurnCompletion
    from nullion.approval_display import approval_display_from_request, research_progress_text
    from nullion.source_observation_contract import POSSIBLY_SUBMITTED, failed_sites_text

    warning = failed_sites_text([("a.test", POSSIBLY_SUBMITTED)])
    # A card saved by an earlier version still holds the answer.
    turn = SimpleNamespace(research_submission={"reason": "question_limit", **(
        {"answer": f"{answer}\n\n{warning}"} if answer else {})}, _possible_submission_warnings=lambda: [warning])
    _TurnCompletion._warn_on_limit_card(turn)
    card = _limit_card(**{key: value for key, value in turn.research_submission.items() if key != "reason"})
    assert approval_display_from_request(card).detail.count(warning) == 1
    assert research_progress_text(card.context["research_budget"]).count(warning) == 1


TAGGED = '<tool_request>{"tool":"request_tool_scope","data":{"tool_names":["browser_read_pages"]}}</tool_request>'


@pytest.mark.parametrize("again", [False, True])
@pytest.mark.parametrize("flow", [{}, {"related_observation_scope_deferred": True}])
def test_every_request_asks_once_more_after_a_tagged_tool_request(again, flow):
    result, asked = _run([TAGGED, TAGGED if again else "营业到18点。"], tool_flow_context=flow)
    assert len(asked) == 2 and "tool_request" not in str(asked[1]["messages"])
    assert result.final_text == (BROKEN_REPLY if again else "营业到18点。")


CUT_OFF = ['<tool_use name="opaque" />', '<tool_use name="calendar_list">', '<tool_use name="calendar_list">\n{"day": 1}',
           '<tool_call>\n{"name": "web_search", "query": "公园"', '<tool:scheduler_read/>', '<request_tool_scope/>',
           '<tool_use name="find" when="a > b" />']


@pytest.mark.parametrize("raw", CUT_OFF)
def test_a_cut_off_or_short_tagged_call_is_asked_for_again(raw):
    result, asked = _run([raw, "营业到18点。"])
    assert len(asked) == 2 and result.final_text == "营业到18点。"


@pytest.mark.parametrize("text", [
    f"```\n{TAGGED}\n```", "Ein <b>tool_request</b> ist eine Anfrage.", "Wrap it in <tool_call> tags.",
    "The <tool_use/> element is empty.", 'Use <button type="submit"/> or <input name="tool_call">.', "若 a<b 且 c>d"])
def test_a_tagged_example_is_not_a_tool_call(text):
    assert not holds_written_tool_call(text)


@pytest.mark.parametrize("first", ["planned_reads_complete", "native_call_limit", "verified_public_outcomes"])
@pytest.mark.parametrize("owed", [True, False])
@pytest.mark.parametrize("passed", [True, False])
def test_a_limit_passed_after_the_reading_ended_is_explained_only_if_something_is_owed(first, owed, passed):
    budget = ResearchBudget()
    budget.activate()
    budget.finish_research(first)
    if passed:
        _spend(budget, "tokens", 2)
    request = {"tools": [{"name": "file_write"}], "timeout": 60, "system": ""}
    attempt = prepare_model_request(request, budget, protect_answer=True, force_answer=True, open_work=lambda: owed)
    explained = "what was not done and why" in request["system"] and "stopped early" in request["system"]
    assert attempt.phase == "final_answer" and explained is budget.explains_a_stop() is (owed and passed)
    # What ended the reading also decides about Continue, so it only changes if the limit left something undone.
    assert budget.reason == ("question_limit" if owed and passed else first)
    prepare_model_request(dict(request), budget, protect_answer=True, force_answer=True, open_work=lambda: owed)
    assert budget.left_unfinished is (owed and passed), "A second attempt keeps it"


@pytest.mark.parametrize("first", ["scope_selection_stalled", "proof_refused"])
def test_a_request_that_went_in_circles_explains_itself_but_is_not_offered_more(first):
    budget = ResearchBudget()
    budget.activate()
    budget.finish_research(first)
    _spend(budget, "tokens", 2)
    prepare_model_request({"tools": [], "timeout": 60}, budget, protect_answer=True, open_work=lambda: True)
    assert budget.explains_a_stop() and budget.reason == first and not budget.reached_call_limit


def test_an_open_action_that_keeps_its_tools_is_not_called_undone():
    budget = ResearchBudget()
    budget.activate()
    budget.finish_research("planned_reads_complete")
    _spend(budget, "tokens", 2)
    request = {"tools": [{"name": "file_write"}], "timeout": 60, "system": ""}
    attempt = prepare_model_request(request, budget, protect_answer=True, required_action=True, open_work=lambda: True)
    assert attempt.phase == "writing" and request["tools"] and not budget.explains_a_stop()


@pytest.mark.parametrize("goals,owed", [
    ({"fact": "pending"}, False), ({"action": "verified"}, False), ({"action": "pending"}, True),
    ({"artifact": "unavailable"}, True), ({}, False),
    # The final step can still write a draft itself.
    ({"inline_draft": "pending"}, False), ({"inline_draft": "pending", "action": "pending"}, True)])
def test_the_final_step_says_what_the_request_still_owes(monkeypatch, goals, owed):
    from types import SimpleNamespace
    from nullion.agent_turn import prepare

    seen = {}

    class Seen(Exception):
        pass

    def prepare_model_request(options, budget, **given):
        seen.update(given)
        raise Seen

    monkeypatch.setattr(research_budget, "prepare_model_request", prepare_model_request)
    outcomes = {kind: {"kind": kind, "status": status, "required": True} for kind, status in goals.items()}
    turn = SimpleNamespace(checkpoint=SimpleNamespace(outcomes=outcomes) if goals else None, max_iterations=None,
                           budget=None, state={}, results=[], registry=SimpleNamespace(list_specs=lambda: ()))
    prepared = SimpleNamespace(turn=turn, source=SimpleNamespace(scope=None),
                               prompt=SimpleNamespace(options={}, production=False),
                               writer=SimpleNamespace(required_action=False, tool=None,
                                                      inline_draft={} if "inline_draft" in goals else None))
    with pytest.raises(Seen):
        prepare._configure_attempt(prepared, SimpleNamespace(), 5, 1, False)
    assert seen["open_work"]() is owed
