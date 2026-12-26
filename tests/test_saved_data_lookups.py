"""A lookup in Nullion's own saved data that keeps finding the same thing makes room for other work."""
import pytest

from nullion.agent_turn.policy import _exhausted_lookups
from nullion.agent_turn.prepare import _source_context
from nullion.agent_turn.request import _ModelRequest
from nullion.conversation_history_tools import CHAT_HISTORY_SEARCH_TOOL_SPEC
from nullion.memory_tools import _SPECS
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

SAME = {"matches": [{"key": "charger", "value": "bedroom"}]}
NEWS = {"matches": [{"key": "filter", "value": "bathroom"}]}


def _registry():
    registry = ToolRegistry()
    for spec in (*_SPECS.values(), CHAT_HISTORY_SEARCH_TOOL_SPEC,
                 ToolSpec("order_status", "Status", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5)):
        registry.register(spec, lambda call: None)
    return registry


def _run(*rounds):
    """Each round lists (tool, output) or (tool, output, arguments)."""
    results, metadata = [], {}
    for step, calls in enumerate(rounds):
        for tool, output, *arguments in calls:
            identity = f"call-{len(results)}"
            results.append(ToolResult(identity, tool, "completed", output))
            metadata[identity] = {"model_iteration": step, "arguments": arguments[0] if arguments else {}}
    return results, metadata


def _hidden(*rounds):
    return _exhausted_lookups(*_run(*rounds), _registry())


def test_the_same_entry_in_two_more_rounds_is_enough():
    look = [("memory_search", SAME)]
    assert _hidden(look, look) == set()
    assert _hidden(look, look, look) == {"memory_search"}


def test_several_lookups_at_once_count_as_one_round():
    assert _hidden([("memory_search", SAME)] * 5, [("memory_search", SAME)] * 5) == set()


def test_asking_for_tools_in_between_does_not_hide_the_repetition():
    look, scope = [("memory_search", SAME)], [("request_tool_scope", {"scope_changed": False})]
    assert _hidden(look, scope, look, scope, look) == {"memory_search"}


@pytest.mark.parametrize("between", [("memory_save", {"persisted": True}), ("order_status", {"state": "ready"}),
                                     ("chat_history_search", {"matches": ["earlier"]}), ("memory_search", NEWS)])
def test_a_write_or_anything_new_opens_the_lookup_again(between):
    look = [("memory_search", SAME)]
    assert _hidden(look, look, look, [between]) == set()
    assert _hidden(look, look, look, [between], look) == set()


def test_a_status_that_stays_the_same_can_be_asked_again():
    assert _hidden(*[[("order_status", {"state": "waiting"})]] * 6) == set()


def test_the_words_of_the_question_are_not_news():
    rounds = [[("chat_history_search", {"query": word, "matches": ["Soup"]}, {"query": word})] for word in ("cafés", "bistro", "ラーメン")]
    assert _hidden(*rounds) == {"chat_history_search"}


@pytest.mark.parametrize("tool", ["memory_search", "chat_history_search"])
def test_empty_answers_leave_room_for_other_subjects(tool):
    rounds = [[(tool, {"query": word, "matches": []}, {"query": word})]
              for word in ("Allergien", "car", "landlord", "Zahnarzt", "鍵")]
    assert _hidden(*rounds[:3]) == set()
    assert _hidden(*rounds[:4], [(tool, SAME)]) == set()
    assert _hidden(*rounds) == {tool}


def test_calls_without_a_round_number_are_one_round():
    results, metadata = _run(*[[("memory_search", SAME)]] * 6)
    assert _exhausted_lookups(results, {key: {"arguments": {}} for key in metadata}, _registry()) == set()
    assert _exhausted_lookups(results, {}, _registry()) == set()


def test_the_next_page_of_a_saved_reply_is_news():
    rounds = [[("chat_history_search", {"text": page}, {"offset": index})] for index, page in enumerate(("one", "two", "three", "four"))]
    assert _hidden(*rounds) == set()


def _step(*rounds):
    results, metadata = _run(*rounds)
    registry = _registry()
    turn = _ModelRequest(state={"tool_registry": registry, "tool_results": results, "invocation_metadata": metadata,
                                "messages": [{"role": "user", "content": [{"type": "text", "text": "Merke dir das."}]}]},
                         budget=None, listing=None, scheduled_recovery=None, pending_report_outcomes=None,
                         iterations=len(rounds), max_iterations=None)
    source = _source_context(turn)
    return {tool["name"] for tool in source.registry.list_tool_definitions()}, source, registry


def test_the_next_step_offers_the_other_tools_and_says_why():
    look = [("memory_search", SAME)]
    names, source, registry = _step(look, look, look)
    assert "memory_search" not in names and "memory_save" in names
    assert "memory_search" in source.messages[-1]["content"][0]["text"]
    # Only this step's view changes.
    assert "memory_search" in {tool["name"] for tool in registry.list_tool_definitions()}


def test_an_ordinary_second_lookup_changes_nothing():
    look = [("memory_search", SAME)]
    names, source, _ = _step(look, look)
    assert "memory_search" in names
    assert "brought nothing new" not in str(source.messages)
