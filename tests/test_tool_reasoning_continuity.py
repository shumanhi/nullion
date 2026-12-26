"""Provider-native tool reasoning survives a tool-result round trip."""
from types import SimpleNamespace

from hypothesis import example, given, settings, strategies as st

from nullion.model_clients import OpenAIChatCompletionsModelClient as Client
from nullion.model_clients import AnthropicMessagesModelClient


@settings(max_examples=30)
@example(reasoning="", arguments={})
@given(reasoning=st.text(max_size=400), arguments=st.dictionaries(
    st.text(min_size=1, max_size=15), st.one_of(st.none(), st.booleans(), st.integers(), st.text(max_size=40)), max_size=5))
def test_native_reasoning_round_trips_without_changing_tool_identity(reasoning, arguments):
    import json
    choice = SimpleNamespace(finish_reason="tool_calls", message=SimpleNamespace(
        content=None, reasoning_content=reasoning, tool_calls=[SimpleNamespace(
            id="call-1", function=SimpleNamespace(name="observe", arguments=json.dumps(arguments)))]))
    stop, blocks = Client._content_blocks_from_choice(choice)
    wire = Client._serialize_messages([
        {"role": "user", "content": "Observe the selected source."},
        {"role": "assistant", "content": blocks},
        {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "call-1", "content": "observed"}]},
    ])
    assert stop == "tool_use"
    assert wire[1]["reasoning_content"] == reasoning
    assert wire[1]["tool_calls"][0]["id"] == "call-1"
    assert json.loads(wire[1]["tool_calls"][0]["function"]["arguments"]) == arguments
    assert wire[2] == {"role": "tool", "tool_call_id": "call-1", "content": "observed"}


@given(text=st.text(max_size=100), field=st.sampled_from((None, "foreign_field", "api_key")))
def test_foreign_thinking_does_not_invent_provider_fields(text, field):
    wire = Client._serialize_messages([{"role": "assistant", "content": [
        {"type": "thinking", "text": text, "provider_field": field},
        {"type": "tool_use", "id": "call", "name": "observe", "input": {}},
    ]}])
    assert "reasoning_content" not in wire[0]
    assert "api_key" not in wire[0]


@given(text=st.text(max_size=100))
def test_completed_answer_does_not_replay_its_thinking_as_new_history(text):
    wire = Client._serialize_messages([{"role": "assistant", "content": [
        {"type": "thinking", "text": text, "provider_field": "reasoning_content"},
        {"type": "text", "text": "Completed answer."},
    ]}])
    assert wire == [{"role": "assistant", "content": "Completed answer."}]


@given(text=st.text(max_size=100))
def test_provider_change_does_not_forward_foreign_reasoning_blocks(text):
    _, wire = AnthropicMessagesModelClient._serialize_messages([{"role": "assistant", "content": [
        {"type": "thinking", "text": text, "provider_field": "reasoning_content"},
        {"type": "tool_use", "id": "call", "name": "observe", "input": {}},
    ]}])
    assert wire == [{"role": "assistant", "content": [{"type": "tool_use", "id": "call", "name": "observe", "input": {}}]}]


@given(text=st.text(max_size=100), active=st.booleans())
def test_shared_continuation_projection_retains_only_active_native_reasoning(text, active):
    from nullion.agent_turn.context import _model_continuation_content
    content = [None, {"type": "thinking", "text": text, "provider_field": "reasoning_content"},
               {"type": "thinking", "text": "Foreign reasoning"}, {"type": "text", "text": "Visible"}]
    if active:
        content.append({"type": "tool_use", "id": "call", "name": "observe", "input": {}})
    projected = _model_continuation_content(content)
    thinking = [block for block in projected if block.get("type") == "thinking"]
    assert thinking == ([content[1]] if active else [])
    wire = Client._serialize_messages([{"role": "assistant", "content": projected}])
    assert wire[0].get("reasoning_content") == (text if active else None)


@given(text=st.text(max_size=100))
def test_selected_batch_keeps_its_own_reasoning_and_tool_pairs(text):
    from nullion.agent_turn.selection import _approved_selection_messages
    selected = {"type": "tool_use", "id": "selected", "name": "observe", "input": {}}
    sibling = {"type": "tool_use", "id": "sibling", "name": "observe", "input": {}}
    state = {"messages": [{"role": "assistant", "content": [
        {"type": "thinking", "text": text, "provider_field": "reasoning_content"}, selected, sibling]}]}
    messages = _approved_selection_messages(state, selected)
    wire = Client._serialize_messages(messages)
    for message in wire:
        if message.get("tool_calls"):
            assert message["reasoning_content"] == text
    assert wire[-1]["tool_calls"][0]["id"] == "selected"


@given(text=st.text(max_size=100))
def test_source_choice_defers_other_calls_without_losing_native_reasoning(text):
    from nullion.agent_turn.tool_step import _prepare_fresh_batch
    from nullion.tools import ToolRegistry
    choice = {"type": "tool_use", "id": "choice", "name": "request_tool_scope",
              "input": {"capabilities": ["connector"], "source_choice_requested": True}}
    state = {"messages": [], "principal_id": "fixture", "tool_registry": ToolRegistry(), "content": [
        None, {"type": "thinking", "text": text, "provider_field": "reasoning_content"},
        choice, {"type": "tool_use", "id": "deferred", "name": "email_search", "input": {}}]}
    prepared = _prepare_fresh_batch(state)
    wire = Client._serialize_messages(prepared["messages"])
    assert wire[-1]["reasoning_content"] == text
    assert [call["id"] for call in wire[-1]["tool_calls"]] == ["choice"]
