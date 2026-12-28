"""A relationship duplicated into the optional effect must not bind an unrelated request."""
from copy import deepcopy
from types import SimpleNamespace

from hypothesis import given, strategies as st

from nullion.turn_dispatch_graph import TurnDispatchPolicy, route_turn_dispatch_with_context


def separate_payload():
    return dict(relationship="separate", effect="separate", confidence=0.95, target_index=None,
                target_is_explicit=False, background_reference=None, plausible_target_indexes=[])


def dispatch(payload, message, *, incoming=False):
    calls = []

    def create(**kwargs):
        calls.append(kwargs)
        return {"stop_reason": "tool_use", "content": [{"type": "tool_use", "id": "selection",
                "name": "SelectTurnRelationship", "input": payload}]}

    original = deepcopy(payload)
    result = route_turn_dispatch_with_context(message, active_turn_ids=("current", "recent"),
        active_turn_texts=("Whsts the latest on cnn.com?", "Generate a pdf with random fact"),
        active_turn_followup_evidence=incoming, model_client=SimpleNamespace(create=create))
    assert payload == original and len(calls) == 1
    return result


@given(message=st.sampled_from(["Can u check my latest emails?", "メールを確認して", "¿Qué correos recibí?"]),
       confidence=st.sampled_from([0.55, 0.95, 1.0]), plausible=st.sampled_from([None, []]))
def test_repeated_independent_label_is_equivalent_to_omitted_effect(message, confidence, plausible):
    payload = dict(separate_payload(), confidence=confidence, plausible_target_indexes=plausible)
    result = dispatch(payload, message)
    assert result == dispatch({k: v for k, v in payload.items() if k != "effect"}, message)
    assert result.policy == TurnDispatchPolicy.PARALLEL
    assert not result.clarification_targets and not result.dependency_turn_ids
    assert result.reason == "model_structured_separate"


@given(change=st.sampled_from([
    {"relationship": "ambiguous"}, {"relationship": "follow_up"}, {"confidence": 0.54},
    {"effect": "unknown"}, {"target_index": 0}, {"target_is_explicit": True},
    {"plausible_target_indexes": [1]}, {"background_reference": "前の件"}, {"unrecognized": True},
]))
def test_uncertain_or_conflicting_repeated_label_still_asks(change):
    result = dispatch({**separate_payload(), **change}, "前の件")
    assert result.clarification_targets and not result.dependency_turn_ids


@given(option=st.sampled_from(["3", "３", "٣", "1", "2", "4"]),
       intervening=st.sampled_from(["result", "menu", "other_request", "unknown", "pending"]))
def test_only_uncontested_separate_choice_survives_late_result(option, intervening):
    from nullion.runtime_store import RuntimeStore
    from nullion.turn_dispatch_choices import dispatch_choice_question, selected_dispatch_choice
    from tests.test_turn_dispatch_choices import add_target, pending

    store = RuntimeStore()
    add_target(store, "a", "資料")
    add_target(store, "b", "会議")
    add_target(store, "question", "修正して")
    pending(store)
    if intervening != "unknown":
        store.add_conversation_event({"event_type": "conversation.turn_recorded", "conversation_id": "chat:1",
            "turn_id": "other" if intervening == "other_request" else "question"})
    late = {"event_type": "conversation.chat_turn", "conversation_id": "chat:1",
            "turn_id": "a", "assistant_reply": "1. 東京\n2. 京都\n3. 大阪"}
    if intervening == "menu":
        late["numbered_choices"] = ["A", "B", "C"]
    if intervening == "pending":
        late["pending_request"] = {"id": "approval"}
    store.add_conversation_event(late)
    result = selected_dispatch_choice(store, "chat:1", option)
    assert result.resolved_message == "修正して" and not result.dependency_turn_ids
    if intervening == "result" and int(option) == 3:
        assert result.reason == "numbered_dispatch_choice"
        assert selected_dispatch_choice(store, "chat:1", option) is None
    else:
        assert dispatch_choice_question(result)


@given(case=st.sampled_from(["separate", "broken", "empty", "low", "ambiguous", "timeout", "incomplete"]))
def test_unparsed_dispatch_text_gets_one_bounded_structured_recovery(case):
    import json

    requests = []

    def create(**request):
        requests.append(request)
        if len(requests) == 1:
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text":
                'SelectTurnRelationship{effect:<|"|>separate<|"|>,relationship:<|"|>separate<|"|>}'}]}
        if case == "timeout":
            raise TimeoutError
        body = {"relationship": "separate", "confidence": 0.95}
        if case == "ambiguous":
            body = {"relationship": "ambiguous", "confidence": 0.95}
        if case == "low":
            body["confidence"] = 0.2
        if case == "incomplete":
            del body["confidence"]
        value = {"broken": "{", "empty": ""}.get(case, json.dumps(body))
        return {"stop_reason": "end_turn", "content": [{"type": "text", "text": value}]}

    decision = route_turn_dispatch_with_context("Can u check my latest emails?", active_turn_ids=("a", "b"),
        active_turn_texts=("3", "Generate a pdf with random fact"), model_client=SimpleNamespace(create=create))
    assert len(requests) == 2 and requests[1]["tools"] == []
    assert requests[0]["messages"] == requests[1]["messages"]
    assert not decision.dependency_turn_ids
    assert bool(decision.clarification_targets) == (case != "separate")


@given(message=st.sampled_from(["Wgsts latest in my email today", "最新のメールを確認して", "Mis mensajes de hoy"]),
       effect=st.sampled_from(["background_follow_up", "interrupt", "revise", "continue"]))
def test_nonexplicit_background_echo_does_not_bind_another_task(message, effect):
    payload = dict(relationship="follow_up", effect=effect, confidence=0.95, target_index=0,
                   target_is_explicit=False, background_reference=message)
    result = dispatch(payload, message)
    assert not result.dependency_turn_ids
    assert bool(result.clarification_targets) == (effect != "background_follow_up")
    assert dispatch(payload, message, incoming=True).clarification_targets


@given(message=st.sampled_from(["比較して", "En reprenant ce résultat", "Use those figures"]))
def test_explicit_or_incomplete_background_echo_is_not_silently_detached(message):
    payload = dict(relationship="follow_up", effect="background_follow_up", confidence=0.95,
                   target_index=0, background_reference=message)
    assert dispatch(dict(payload, target_is_explicit=True), message).dependency_turn_ids == ("current",)
    assert dispatch(payload, message).clarification_targets
    assert dispatch(dict(payload, target_is_explicit=False, plausible_target_indexes=[999]), message).clarification_targets


@given(reason=st.sampled_from(["dispatch:model_structured_separate", "dispatch:no_active_turn", "default_independent",
                               "dispatch:model_structured_follow_up", "dispatch:model_structured_unanchored_background_request", None]),
       linked=st.booleans(), topic=st.sampled_from(["今夜の催し", "ピーナッツアレルギーがあります", "ฉันแพ้ถั่ว", "Always answer in German", "¿Y mañana?"]))
def test_only_a_request_found_separate_is_answered_without_the_earlier_answers(reason, linked, topic):
    import json

    from nullion.chat_operator import _conversation_context_turns, _earlier_messages_prompt
    from nullion.runtime_store import RuntimeStore
    from nullion.conversation_runtime import ConversationTurnDisposition

    thread = [{"user": topic, "assistant": "Bear Belly\n1. Bären"}, {"user": "1", "assistant": "Gorditos"}]
    turn = SimpleNamespace(turn_id="now", parent_turn_id="before" if linked else None, disposition_reason=reason,
        disposition=ConversationTurnDisposition.CONTINUE if linked else ConversationTurnDisposition.INDEPENDENT)
    fresh = reason == "dispatch:model_structured_separate" and not linked
    assert _conversation_context_turns(SimpleNamespace(turn=turn), thread) == ([] if fresh else thread)
    store = RuntimeStore()
    for index, row in enumerate(thread):
        store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": "chat", "turn_id": str(index),
                                      "user_message": row["user"], "assistant_reply": row["assistant"]})
    said = _earlier_messages_prompt(SimpleNamespace(store=store), "chat", shown=0, separate=fresh)
    assert json.dumps(topic, ensure_ascii=False) in said and "Bear" not in said and "Gorditos" not in said and '"1"' not in said
    assert _earlier_messages_prompt(SimpleNamespace(store=store), "chat", shown=2, separate=fresh) is None


@given(message=st.sampled_from(["Can u check my latest emails?", "メールを確認して", "¿Qué correos recibí?"]),
       confidence=st.sampled_from([0.54, 0.55, 0.98]), incoming=st.booleans())
def test_the_short_answer_for_an_independent_request_decides_the_same(message, confidence, incoming):
    from nullion.turn_dispatch_graph import _turn_relationship_tool

    # The person waits for every field that is written, and only these two decide here.
    short = {"relationship": "separate", "confidence": confidence}
    assert set(_turn_relationship_tool()["input_schema"]["required"]) == set(short)
    assert dispatch(short, message, incoming=incoming) == dispatch(
        {**separate_payload(), "effect": None, "confidence": confidence}, message, incoming=incoming)
