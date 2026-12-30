"""The form asks whether a goal is a list. Its plan comes from a question of its own, before any tool runs."""
from copy import deepcopy
from types import SimpleNamespace

from jsonschema import Draft202012Validator
import pytest

from nullion.agent_turn import list_plan
from nullion.request_outcomes import apply_scope
from nullion.turn_context_policy import _SCOPE_REQUEST_TOOL_SPEC

FORM = {"name": "request_tool_scope", "description": "", "input_schema": _SCOPE_REQUEST_TOOL_SPEC.input_schema}
PLAN = {"answer": {"id": "name", "label": "名前"}, "timing": [], "fields": []}


class Model:
    def __init__(self, *replies):
        self.replies, self.asked = list(replies), []

    def create(self, **options):
        self.asked.append(options)
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return {"content": [{"type": "tool_use", "id": "x", "name": "plan_lists", "input": reply}], "usage": {}}


def goal(name="picks", **extra):
    return {"id": name, "description": "三つの喫茶店", **extra}


def step(model, *goals, capabilities=("web",), known=None, form=None, messages=(), user_message="喫茶店を三つ"):
    call = {"type": "tool_use", "id": "t", "name": "request_tool_scope",
            "input": {"capabilities": list(capabilities), "required_outcomes": list(goals)}}
    turn = SimpleNamespace(
        state={"messages": list(messages), "user_message": user_message, "tool_flow_context": {"known_user_context": "Likes tea"}},
        usage={}, results=[], iterations=1, checkpoint=SimpleNamespace(outcomes=known) if known else None,
        registry=SimpleNamespace(list_tool_definitions=lambda: [FORM]))
    prepared = SimpleNamespace(turn=turn, provider=SimpleNamespace(client=model))
    attempt = SimpleNamespace(options={"max_tokens": 9, "tools": [], "messages": [], "system": "", "text_delta_callback": print},
                              tools=[form or list_plan.ask_only_whether(FORM)], response={"content": [call]})
    list_plan.plan_lists(prepared, attempt)
    return call["input"]["required_outcomes"], turn


def test_a_list_gets_its_plan_and_an_ordinary_goal_costs_nothing():
    model = Model({"lists": [{"id": "picks", **PLAN}]})
    (picks, fact), turn = step(model, goal(is_list=True), goal("fact", is_list=False))
    assert picks == goal(itemized=PLAN) and fact == goal("fact")
    assert len(model.asked) == 1 and turn.usage["model_calls"] == 1 and "text_delta_callback" not in model.asked[0]
    assert apply_scope({}, {"capabilities": ["web"], "required_outcomes": [picks, fact]}, [])["picks"]["itemized"]
    silent = Model()
    assert step(silent, goal(is_list=False))[0] == [goal()] and not silent.asked


def test_the_question_takes_the_registered_plan_and_nothing_else():
    model = Model({"lists": [{"id": "picks", **PLAN}]})
    step(model, goal(is_list=True))
    tool, = model.asked[0]["tools"]
    Draft202012Validator.check_schema(tool["input_schema"])
    full = {**PLAN, "requested_details": [], "requested_kind": [], "named_sources": [], "saved_links": []}
    field = {"id": "price", "label": "値段", "role": "requested_fact"}
    check = Draft202012Validator(tool["input_schema"])
    assert check.is_valid({"lists": [{"id": "picks", **full, "fields": [field]}]})
    assert not check.is_valid({"lists": [{"id": "other", **full}]})
    assert not check.is_valid({"lists": [{"id": "picks", **full, "fields": [{**field, "role": "?"}]}]})


@pytest.mark.parametrize("first", [RuntimeError("down"), {}, {"lists": []}, {"lists": [{"id": "picks"}]}, {"lists": "?"}])
def test_an_unusable_answer_is_asked_for_once_more(first):
    model = Model(first, {"lists": [{"id": "picks", **PLAN}]})
    assert step(model, goal(is_list=True))[0] == [goal(itemized=PLAN)]


def test_without_a_plan_the_goal_stays_an_ordinary_one():
    rows, _ = step(Model(RuntimeError("down"), RuntimeError("down")), goal(is_list=True))
    assert rows == [goal()] and apply_scope({}, {"required_outcomes": rows}, [])["picks"]["status"] == "pending"


def test_both_tries_share_one_time_limit(monkeypatch):
    now, limits = [100.0], []
    monkeypatch.setattr(list_plan.time, "monotonic", lambda: now[0])

    def call_model(create, options, *, time_limit, **_):
        limits.append(time_limit)
        now[0] += spent
        raise TimeoutError

    monkeypatch.setattr("nullion.research_budget.call_model", call_model)
    spent = 20
    assert step(Model(), goal(is_list=True))[0] == [goal()] and limits == [45, 25]
    limits.clear()
    spent = 45
    assert step(Model(), goal(is_list=True))[0] == [goal()] and limits == [45]


def test_a_job_gets_neither_the_question_nor_the_call():
    from nullion.agent_turn.prepare import _foreground_scope_definition
    from nullion.cron_execution_tools import scheduled_model_tool

    form = _foreground_scope_definition(scheduled_model_tool(FORM), initial=False)
    fields = form["input_schema"]["properties"]["required_outcomes"]["items"]["properties"]
    assert not {"is_list", "itemized"} & fields.keys()
    model = Model()
    assert step(model, goal(), form=form)[0] == [goal()]
    assert step(model, goal(is_list=True), form=form)[0] == [goal()] and not model.asked


def test_only_the_lists_without_a_plan_are_asked_for_again():
    model = Model({"lists": [{"id": "a", **PLAN}]}, {"lists": [{"id": "whatever", **PLAN}]})
    rows, _ = step(model, goal("a", is_list=True), goal("b", is_list=True))
    assert [row["itemized"] for row in rows] == [PLAN, PLAN]
    assert '"id": "a"' not in str(model.asked[1]["messages"][-1])


@pytest.mark.parametrize("row, more", [
    (goal(is_list=True), {"capabilities": ("connector",)}),
    (goal(is_list=True, kind="action"), {}),
    (goal(is_list=True), {"known": {"picks": {"itemized": {"fields": []}}}}),
    (goal(is_list=True, itemized=PLAN), {}),
], ids=["no web", "a change", "planned before", "plan already sent"])
def test_no_question_where_no_new_list_can_be(row, more):
    model = Model()
    rows, _ = step(model, deepcopy(row), **more)
    assert not model.asked and rows == [{key: value for key, value in row.items() if key != "is_list"}]


def test_the_question_has_the_conversation_and_no_tool_results():
    model = Model({"lists": [{"id": "picks", **PLAN}]})
    text = lambda words: [{"type": "text", "text": words}]
    step(model, goal(is_list=True), messages=[
        {"role": "system", "content": text("internal rules")}, {"role": "assistant", "content": text("welcome")},
        {"role": "user", "content": text("京都の喫茶店")}, {"role": "assistant", "content": text("A" * 9_000)},
        {"role": "user", "content": text("喫茶店を三つ")},
        {"role": "assistant", "content": [{"type": "tool_use", "id": "1", "name": "web_search", "input": {}}]},
        {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "1", "content": text("page words")}]}])
    sent = model.asked[0]["messages"]
    assert [row["role"] for row in sent] == ["user", "assistant", "user"]
    assert "京都" in str(sent[0]) and "喫茶店を三つ" in str(sent[-1]) and "Likes tea" in str(sent[-1])
    assert not any(words in str(sent) for words in ("internal rules", "page words", "welcome")) and len(str(sent)) < 5_000


@pytest.mark.parametrize("known", [None, {"pdf": {"kind": "artifact", "required": True}}])
def test_no_list_is_planned_when_the_result_is_a_file(known):
    # Only a written answer proves a list item by item, and nobody writes one beside the file.
    silent = Model()
    file = [] if known else [goal("pdf", kind="artifact", is_list=False)]
    rows, _ = step(silent, goal(is_list=True), *file, known=known)
    assert rows[0] == goal() and not silent.asked


def test_an_optional_file_changes_nothing_for_a_list():
    model = Model({"lists": [{"id": "picks", **PLAN}]})
    rows, _ = step(model, goal(is_list=True), goal("pdf", kind="artifact", required=False, is_list=False))
    assert rows[0] == goal(itemized=PLAN)
