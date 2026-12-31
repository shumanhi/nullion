"""At a limit a request goes on by itself while it still gets somewhere, and then it hands over what it has."""
from functools import partial
from types import SimpleNamespace

import pytest

from nullion.research_budget import (
    MOST_ALLOWANCE, QUESTION_LIMITS, ResearchBudget, after_tool, approved_research_usage, before_tool, research_context,
    suspended_research_usage)
from nullion.tools import ToolInvocation, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

READ = ToolSpec("pages_read", "Read a page", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5, capability_tags=("web",))
SAVE = ToolSpec("note_save", "Save a note", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5)
PAGE = "Музей открыт сегодня с десяти до шести вход свободный для всех гостей города каждый день кроме понедельника"


def _use(budget, spec, number, output, *, status="completed"):
    invocation = ToolInvocation(f"i{number}", spec.name, "telegram:1", {"n": output if spec is SAVE else number})
    if (refused := before_tool(spec, invocation)) is not None:
        return refused
    result = ToolResult(invocation.invocation_id, spec.name, status, {"text": output, "captured_at": number})
    after_tool(spec, invocation, result)
    return result


def _reads_until_closed(text, spec=READ, status="completed"):
    with research_context() as budget:
        budget.activate()
        for number in range(400):
            refused = _use(budget, spec, number, text(number), status=status)
            if refused.status == "failed" and (refused.output or {}).get("reason") == "research_budget_exhausted":
                return budget, number
        return budget, None


def test_reading_goes_on_while_each_page_says_something_new():
    budget, read = _reads_until_closed(lambda n: " ".join(f"слово{n}x{i}" for i in range(20)))
    assert read == budget.portion()["native_calls"] * MOST_ALLOWANCE and budget.reason == "native_call_limit"


def test_the_same_page_again_adds_once_at_most():
    budget, read = _reads_until_closed(lambda n: PAGE)
    assert budget.new_results == 1 and read == budget.portion()["native_calls"] * 1.5


@pytest.mark.parametrize("status", ["failed", "denied"])
def test_failed_reads_add_nothing(status):
    budget, read = _reads_until_closed(lambda n: f"{PAGE} {n}", status=status)
    assert read == budget.portion()["native_calls"] and budget.additions == 0


def _spend(budget, tokens):
    budget.record_stage("review", 0, tokens)


@pytest.mark.parametrize("scheduled", [False, True])
def test_tokens_follow_the_same_rule(monkeypatch, scheduled):
    monkeypatch.setenv("NULLION_JOB_TOKENS", str(QUESTION_LIMITS["tokens"]))
    with research_context() as budget:
        budget.activate()
        budget.scheduled = scheduled
        half = QUESTION_LIMITS["tokens"] // 2
        _spend(budget, 2 * half)
        for number in (1, 2):
            _use(budget, SAVE, number, f"запись {number}")
            assert not budget.writing(), number
            _spend(budget, half)
        _use(budget, SAVE, 3, "запись 3")
        assert budget.writing() and budget.reason == ("job_token_limit" if scheduled else "question_limit")


def test_the_same_action_again_is_no_progress_and_a_closed_goal_is():
    with research_context() as budget:
        budget.activate()
        for number in range(3):
            _use(budget, SAVE, number, "запись")
        assert budget.new_results == 1
        _spend(budget, QUESTION_LIMITS["tokens"])
        assert not budget.writing()
        _spend(budget, QUESTION_LIMITS["tokens"] // 2)
        budget.closed_goals = 1
        assert not budget.writing() and budget.additions == 2


def test_a_turn_keeps_room_for_its_answer():
    budget = ResearchBudget(effort="extended", new_results=5, most_steps=48)
    budget.activate()
    budget.model_calls = budget.portion()["model_calls"]
    assert budget.writing() and budget.additions == 0


def test_a_pause_keeps_the_additions_and_continue_starts_from_them():
    budget = ResearchBudget(new_results=1)
    budget.activate()
    budget.native_calls = budget.portion()["native_calls"]
    assert not budget.writing() and budget.additions == 1
    raised = budget.limits()
    after_pause = ResearchBudget()
    after_pause.restore(suspended_research_usage(budget.usage()))
    assert after_pause.limits() == raised
    pause = {"limits": raised, "portion": budget.portion()}
    continued = ResearchBudget()
    continued.restore(suspended_research_usage(approved_research_usage(budget.usage(), pause, 1)))
    assert continued.additions == 0
    assert continued.limits()["native_calls"] == raised["native_calls"] + budget.portion()["native_calls"]


GOALS = {"send": {"kind": "action", "description": "Отправить письмо", "required": True, "status": "pending"},
         "find": {"kind": "fact", "description": "Время работы", "required": True, "status": "pending"},
         "done": {"kind": "fact", "description": "Адрес", "required": True, "status": "verified"}}


def _reply(text, goals, *, reason="question_limit", findings=(), late=False, **state):
    state = {"research_final_text": reason == "question_limit", "tool_registry": None, **state}
    from nullion.agent_turn.completion import _TurnCompletion

    turn = SimpleNamespace(final_text=text, raw_tool_payload_blocked=False, model_timed_out=False, model_response_failed=False,
                           answer_brought_back=False,
                           state=state, research_submission={"reason": reason, "findings": list(findings)},
                           workflow=SimpleNamespace(outcomes=goals),
                           budget=ResearchBudget(left_unfinished=late))
    turn._with_open_goals = partial(_TurnCompletion._with_open_goals, turn)
    return _TurnCompletion._reply_at_a_limit(turn)


@pytest.mark.parametrize("status", ["pending", "blocked"])
def test_an_action_that_was_not_done_is_the_first_line(status):
    goals = {**GOALS, "send": {**GOALS["send"], "status": status}}
    reply = _reply("Черновик готов.", goals)
    assert reply.splitlines()[0] == "Not done: Отправить письмо"
    assert "Черновик готов." in reply and "Время работы" in reply.split("Черновик готов.")[1]
    assert "Адрес" not in reply and reply.count("Отправить письмо") == 1


def test_a_finished_action_is_not_called_undone():
    goals = {**GOALS, "send": {**GOALS["send"], "status": "verified"}}
    assert _reply("Письмо отправлено.", goals).startswith("Письмо отправлено.")


@pytest.mark.parametrize("text, reason, state, usable", [
    ("Открыто до шести.", "native_call_limit", {"research_final_text": True}, True),
    ("Сейчас посмотрю дальше.", "native_call_limit", {}, False),
    ('<tool_request>{"tool":"request_tool_scope","data":{"tool_names":["browser_read_pages"]}}</tool_request>',
     "native_call_limit", {"research_final_text": True}, False),
    ('{"answer": "Откры', "native_call_limit", {"research_final_text": True}, False),
    ("Tool scope updated.", "question_limit", {"research_final_text": False}, False),
    ("I couldn’t finish.", "question_limit", {"response_presentation": {"empty_answer": True}}, False),
    ("", "question_limit", {}, False), (None, "question_limit", {}, False)])
def test_only_something_usable_replaces_the_question(text, reason, state, usable):
    assert bool(_reply(text, GOALS, reason=reason, **state)) is usable


@pytest.mark.parametrize("late, found, warned", [(True, False, True), (True, True, False), (False, False, False)])
def test_an_unconfirmed_answer_keeps_its_warning_if_the_total_limit_came_later(late, found, warned):
    goals = {**GOALS, "find": {**GOALS["find"], "status": "verified" if found else "pending"}}
    reply = _reply("Открыто до шести.", goals, late=late)
    assert reply.startswith("Not done: Отправить письмо")
    assert ("not confirmed against the sources" in reply) is warned


@pytest.mark.parametrize("reason, late", [("question_limit", False), ("question_limit", True), ("native_call_limit", True)])
@pytest.mark.parametrize("findings", [(), ("Музей открыт до шести.",)])
def test_a_list_in_plain_text_stays_at_a_limit_with_one_warning(reason, late, findings):
    from nullion.agent_turn.completion import unconfirmed_answer

    reply = _reply(unconfirmed_answer("| Музей | 10 € |"), GOALS, reason=reason, late=late, findings=findings, research_final_text=True)
    assert reply.count("not confirmed against the sources") == 1 and "| Музей | 10 € |" in reply
    assert "Музей открыт" not in reply


def test_proven_findings_are_enough():
    reply = _reply(None, GOALS, reason="native_call_limit", findings=["Музей открыт до шести."])
    assert reply.startswith("Not done:") and "Музей открыт до шести." in reply and "Время работы" in reply


def test_an_action_that_ran_without_closing_its_goal_is_only_not_confirmed():
    sent = ToolResult("s1", "mail_send", "completed", {"sent": True})
    assert _reply("Готово.", GOALS, tool_results=[sent]).splitlines()[0] == "Not confirmed: Отправить письмо"


def test_with_two_open_actions_nobody_is_told_that_both_ran():
    goals = {**GOALS, "other": {**next(row for row in GOALS.values() if row["kind"] == "action"), "description": "Поставить напоминание"}}
    reply = _reply("Готово.", goals, tool_results=[ToolResult("s1", "reminder_create", "completed", {"id": "r"})])
    assert reply.splitlines()[0] == "Not done or not confirmed: Отправить письмо; Поставить напоминание"


def test_every_read_with_new_text_is_progress_and_choosing_tools_is_not():
    """Seen on stage: 15 files, each with something new, and the request still stopped at the first limit."""
    from nullion.turn_context_policy import _SCOPE_REQUEST_TOOL_SPEC

    local = ToolSpec("file_read", "Read a file", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5, capability_tags=("local_files",))
    with research_context() as budget:
        budget.activate()
        _use(budget, _SCOPE_REQUEST_TOOL_SPEC, 1, "совсем новые слова")
        assert budget.new_results == 0
        _use(budget, local, 2, PAGE)
        _use(budget, local, 3, PAGE)
        assert budget.new_results == 1
