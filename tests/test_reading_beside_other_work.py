"""Public reading is as strong beside a reminder, the weather, a file or an account as alone, and never owns such a turn."""
from types import SimpleNamespace

import pytest

from nullion.public_reading import only_reads_public_pages, reads_public_pages
from nullion.tools import ToolInvocation, ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence, TurnToolScopeDecision
from test_search_refusals import FIRST, SECOND, batch, clock, results  # noqa: F401

BACKUP = ["https://example.com/new-books"]
SHOP = "https://shop.example.com/find?product=lampe"
FACT = {"id": "w", "kind": "fact", "description": "wichtigste Funde"}
# The other part of the request: its words, what the plan adds, and the tool it needs.
OTHERS = {
    "weather": ("Quoi de neuf, et quel temps fait-il ?", {
        "capabilities": ["web", "weather"], "tool_names": ["weather_forecast"], "required_tool_names": ["weather_forecast"],
        "required_outcomes": [FACT, {"id": "o", "kind": "fact", "description": "la météo"}]}, "weather_forecast"),
    "reminder": ("新刊を調べて、明日リマインドして", {
        "capabilities": ["web", "scheduler_mutate"], "scheduler_action": "mutate", "tool_names": ["set_reminder"],
        "required_tool_names": ["set_reminder"],
        "required_outcomes": [FACT, {"id": "o", "kind": "action", "description": "リマインダー"}]}, "set_reminder"),
    "file": ("اقرأ الملف وابحث عن الجديد", {
        "capabilities": ["web", "local_files"], "tool_names": ["file_read"], "required_tool_names": ["file_read"],
        "required_outcomes": [FACT, {"id": "o", "kind": "fact", "description": "الملف"}]}, "file_read"),
    "account": ("Busca novedades y mira mi calendario", {
        "capabilities": ["web", "connector"], "tool_names": ["calendar_list"], "required_tool_names": ["calendar_list"],
        "connector_app_ids": ["google-calendar"], "source_user_requested": True, "source_evidence": "mira mi calendario",
        "required_outcomes": [FACT, {"id": "o", "kind": "fact", "description": "agenda"}]}, "calendar_list"),
}


@pytest.fixture(autouse=True)
def calendar_is_connected(monkeypatch):
    from nullion import turn_context_policy as policy

    monkeypatch.setattr(policy, "_active_connector_provider_context", lambda: [{
        "provider_id": "example", "structured_tools": ["calendar_list"], "active_app_ids": ["google-calendar"]}])


def tools(*, search=False, scheduled=False):
    registry = ToolRegistry()
    read, write = ToolSideEffectClass.READ, ToolSideEffectClass.WRITE
    for name, tags, effect in (
            ("browser_read_pages", ("web",), read), ("browser_run_task", ("web",), read),
            ("weather_forecast", ("weather", "forecast"), read), ("file_read", ("local_files",), read),
            ("calendar_list", ("calendar", "connector", "account_read"), read),
            ("set_reminder", ("scheduler", "reminder"), write), ("create_cron", ("scheduler", "cron"), write),
            *([("web_search", ("web",), read)] if search else [])):
        batched = {"browser_read_pages": ("pages", "independent_pages"), "web_search": ("queries", "independent_queries")}
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 3, capability_tags=tags,
                                   independent_batch=batched.get(name, ())), lambda _: None)
    if scheduled:
        registry.scheduled_task_execution_registry = True
    return registry


def plan(arguments, message="Quoi de neuf ?", **options):
    scoped = ScopedTurnToolRegistry(tools(**options), evidence=TurnToolEvidence(current_user_message=message),
                                    tool_scope_decision=TurnToolScopeDecision(valid=True))
    result, widened = scoped.apply_scope_request(ToolInvocation("s", "request_tool_scope", "member", arguments))
    assert result.status == "completed", result
    return result, widened


def beside(part, *, readers=("browser_read_pages",), **more):
    """The same public reading, alone or beside another part."""
    message, other, needed = OTHERS[part] if part else (
        "Quoi de neuf ?", {"capabilities": ["web"], "required_outcomes": [FACT]}, None)
    arguments = {**other, "initial_public_search": ["a", "b"], "research_effort": "standard", **more,
                 **{key: [*readers, *other.get(key, ())] for key in ("tool_names", "required_tool_names")}}
    return arguments, message, needed


PARTS = [None, *OTHERS]


@pytest.mark.parametrize("name", ["web", "browser"])
@pytest.mark.parametrize("part", PARTS)
def test_a_plan_keeps_its_searches_its_own_pages_and_every_other_tool(part, name):
    arguments, message, needed = beside(part, backup_public_pages=BACKUP, named_site_search_pages=[SHOP])
    arguments["capabilities"] = [name if value == "web" else value for value in arguments["capabilities"]]
    result, scope = plan(arguments, message)
    assert result.output["initial_public_search"] == ["a", "b"]
    assert result.output["backup_public_pages"] == BACKUP
    assert result.output["named_site_search_pages"] == [SHOP]
    assert scope.can_invoke_tool("browser_read_pages")
    if needed:
        assert scope.can_invoke_tool(needed) and needed in result.output["required_tool_names"]


@pytest.mark.parametrize("part", PARTS)
def test_known_pages_are_kept(part):
    arguments, message, _ = beside(part, initial_public_pages=[SHOP])
    del arguments["initial_public_search"]
    assert plan(arguments, message)[0].output["initial_public_pages"] == [SHOP]


@pytest.mark.parametrize("part", OTHERS)
def test_a_list_never_hides_the_other_part(part):
    listed = {**FACT, "itemized": {"allow_alternative_items": True, "fields": [
        {"id": "n", "label": "Titel", "kind": "fact", "presentation": "item_identity"}]}}
    arguments, message, needed = beside(part)
    arguments["required_outcomes"] = [listed, arguments["required_outcomes"][1]]
    result, scope = plan(arguments, message)
    assert scope.can_invoke_tool(needed) and needed in result.output["required_tool_names"]
    # With a search tool, the list gets it as it would alone.
    assert plan(arguments, message, search=True)[1].can_invoke_tool("web_search")


@pytest.mark.parametrize("part", [None, "weather", "file", "account"])
def test_values_for_a_site_take_the_worker_and_leave_the_other_part_required(part):
    arguments, message, needed = beside(part, site_values=["75001"])
    result, scope = plan(arguments, message)
    assert set(result.output["required_tool_names"]) == {"browser_run_task", *filter(None, [needed])}
    assert "initial_public_search" not in result.output and scope.can_invoke_tool("browser_run_task")


def test_a_scheduled_run_and_the_instructions_of_a_job_are_unchanged():
    arguments, message, _ = beside("weather", backup_public_pages=BACKUP)
    output = plan(arguments, message, scheduled=True)[0].output
    assert not {"initial_public_search", "backup_public_pages"}.intersection(output)
    # A job that will search later has no question to answer now.
    arguments, message, _ = beside("reminder", backup_public_pages=BACKUP)
    arguments["required_outcomes"] = [{"id": "o", "kind": "action", "description": "毎朝調べる"}]
    output = plan(arguments, message)[0].output
    assert not {"initial_public_search", "backup_public_pages"}.intersection(output)


def run(part, *steps, **options):
    """Drive the real plan through its reads. Each step answers the batch before it."""
    from nullion.agent_turn.discovery import _research_transition
    from nullion.research_budget import research_context

    readers = ("web_search", "browser_read_pages") if options.get("search") else ("browser_read_pages",)
    arguments, message, _ = beside(part, readers=readers)
    scope, registry = plan(arguments, message, **options)
    goals = {row["id"]: {**row, "required": True, "status": "pending", "evidence": []}
             for row in arguments["required_outcomes"]}
    state = {"tool_registry": registry, "user_message": message, "tool_results": [scope], "messages": [],
             "invocation_metadata": {}}
    batches, receipt = [], scope
    with research_context() as budget:
        budget.activate()
        for answer in (*steps, None):
            step = _research_transition(state, SimpleNamespace(outcomes=goals), [receipt])
            state.update({"pending_tool_batch": None, **step})
            calls = state["pending_tool_batch"] or []
            batches.append([(call["name"], [page["url"] for page in call["input"].get("pages", ())]
                             or call["input"].get("queries") or [call["input"].get("query")]) for call in calls])
            if answer is None or not calls:
                break
            status, output = answer
            receipt = ToolResult(f"r{len(batches)}", calls[0]["name"], status, output)
            state["invocation_metadata"][receipt.invocation_id] = {
                "tool_use_id": calls[0]["id"], "arguments": calls[0]["input"]}
            state["tool_results"].append(receipt)
        return batches, budget.reason


ANSWER = batch(results(FIRST, "a", "a.test", "b.test"), results(FIRST, "b", "c.test", "d.test"))


def page(url):
    return {"url": url, "status": "completed", "document_title": "Neu", "text": "Neu heute", "atomic_text_capture": True}


@pytest.mark.parametrize("part", OTHERS)
def test_found_pages_are_opened_as_they_are_alone_and_the_turn_goes_on(clock, part):
    alone, ended = run(None, ("completed", ANSWER))
    assert alone[0] == [("browser_read_pages", [FIRST + "a", FIRST + "b"])]
    opened = alone[1][0][1]
    assert opened
    found = "completed", batch(*map(page, opened))
    alone, ended = run(None, ("completed", ANSWER), found)
    mixed, open_reason = run(part, ("completed", ANSWER), found)
    assert mixed == alone
    # Alone, the reads end the research. Beside another part, the model still has that part to do.
    assert ended == "planned_reads_complete" and not open_reason


HITS = {"result_kind": "public_search_results", "queries": ["a", "b"], "results": [
    {"title": f"Neu {n}", "url": f"https://site{n}.test/a", "canonical_url": f"https://site{n}.test/a", "snippet": "a b",
     "query_index": n % 2} for n in range(4)]}


@pytest.mark.parametrize("part", OTHERS)
def test_results_of_a_search_tool_are_opened_too(clock, part):
    alone, _ = run(None, ("completed", HITS), search=True)
    mixed, reason = run(part, ("completed", HITS), search=True)
    assert alone[0] == mixed[0] == [("web_search", ["a", "b"])]
    assert mixed[1] == alone[1] and mixed[1][0][0] == "browser_read_pages"
    assert not reason


@pytest.mark.parametrize("part", OTHERS)
def test_the_browser_takes_over_from_a_failed_search_tool_and_its_results_are_followed(clock, part):
    batches, reason = run(part, ("failed", {"queries": ["a", "b"]}), ("completed", ANSWER), search=True)
    assert batches[1] == [("browser_read_pages", [FIRST + "a", FIRST + "b"])]
    assert batches[2][0][0] == "browser_read_pages" and not reason


@pytest.mark.parametrize("part", OTHERS)
def test_other_work_never_becomes_public_evidence(part):
    from nullion.agent_turn.destinations import _public_research_scope, _public_source_scope_ready
    from nullion.agent_turn.request import _committed_public_findings
    from nullion.research_recording import _public_results

    arguments, message, _ = beside(part)
    scope, _ = plan(arguments, message)
    goals = {"w": {**FACT, "required": True, "status": "verified", "evidence": []},
             "l": {"id": "l", "kind": "source_link", "required": True, "status": "pending"}}
    assert reads_public_pages(scope.output) and not only_reads_public_pages(scope.output)
    assert not _public_source_scope_ready(scope.output) and not _public_research_scope(scope.output, goals)
    assert not _public_results([scope])
    turn = SimpleNamespace(state={"user_message": message}, results=[scope])
    assert _committed_public_findings(turn, SimpleNamespace(scope=scope.output), SimpleNamespace(outcomes=goals)) == []


@pytest.mark.parametrize("kind, status, closes", [
    ("fact", "pending", True), ("source_link", "pending", True), ("action", "verified", True),
    ("action", "pending", False), ("artifact", "pending", False), ("schedule_disabled", "pending", False)])
def test_the_last_step_writes_only_when_nothing_is_left_to_do(kind, status, closes):
    from nullion.agent_turn.prepare import _only_answers_open

    goals = {"w": {"kind": "fact", "required": True, "status": "pending"},
             "o": {"kind": kind, "required": True, "status": status}}
    assert _only_answers_open(SimpleNamespace(outcomes=goals), {}, SimpleNamespace(list_specs=lambda: ()), ()) is closes


@pytest.mark.parametrize("effect, status, closes", [
    ("WRITE", None, False), ("ACCOUNT_WRITE", "failed", False), ("WRITE", "completed", True), ("READ", None, True)])
def test_a_required_change_without_a_goal_keeps_the_last_step_open(effect, status, closes):
    from nullion.agent_turn.prepare import _only_answers_open
    from nullion.tools import ToolSideEffectClass

    checkpoint = SimpleNamespace(outcomes={"w": {"kind": "fact", "required": True, "status": "pending"}})
    registry = SimpleNamespace(list_specs=lambda: (SimpleNamespace(
        name="任务", side_effect_class=ToolSideEffectClass[effect]),))
    results = [SimpleNamespace(tool_name="任务", status=status)] if status else []
    assert _only_answers_open(checkpoint, {"required_tool_names": ["任务"]}, registry, results) is closes


@pytest.mark.parametrize("values, part, alone", [
    (["web"], True, True), ({"browser"}, True, True), (("web", "browser"), True, True), (["web", "weather"], True, False),
    (["weather"], False, False), ([], False, False), (None, False, False), ("web", False, False), ([["web"]], False, False)])
def test_both_questions_accept_every_stored_form(values, part, alone):
    scope = {"capabilities": values}
    assert (reads_public_pages(scope), only_reads_public_pages(scope)) == (part, alone)
