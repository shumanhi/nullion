import asyncio
import json

import pytest
from hypothesis import given, strategies as st

from nullion.conversation_runtime import ConversationTurnDisposition
from nullion.turn_dispatch_graph import (
    AsyncTurnDispatchTracker,
    TurnDispatchPolicy,
    route_turn_dispatch,
    route_turn_dispatch_with_context,
)


class StructuredDispatchModel:
    def __init__(
        self,
        *,
        relationship: str,
        confidence: float = 0.9,
        effect: str | None = None,
        target_index: int | None = 0,
        target_is_explicit: bool | None = True,
        work_ack_recommended: bool = False,
        background_reference: str | None = None,
    ) -> None:
        self.relationship = relationship
        self.confidence = confidence
        self.effect = effect
        self.target_index = target_index
        self.target_is_explicit = target_is_explicit
        self.work_ack_recommended = work_ack_recommended
        self.background_reference = background_reference
        self.calls: list[dict[str, object]] = []

    def create(self, **kwargs):
        self.calls.append(kwargs)
        payload = {
            "relationship": self.relationship,
            "confidence": self.confidence,
            "work_ack_recommended": self.work_ack_recommended,
        }
        if self.background_reference is not None:
            payload["background_reference"] = self.background_reference
        if self.effect is not None:
            payload["effect"] = self.effect
        if self.target_index is not None:
            payload["target_index"] = self.target_index
        if self.target_is_explicit is not None:
            payload["target_is_explicit"] = self.target_is_explicit
        return {
            "content": [
                {
                    "type": "text",
                    "text": json.dumps(payload),
                }
            ]
        }


def test_turn_dispatch_without_active_turn_runs_immediately():
    decision = route_turn_dispatch("n'importe quoi", active_turn_ids=())

    assert decision.policy is TurnDispatchPolicy.PARALLEL
    assert decision.dependency_turn_ids == ()
    assert decision.reason == "no_active_turn"


def test_turn_dispatch_with_active_turn_fails_open_without_structured_model_decision():
    decision = route_turn_dispatch("actualmente en un archivo de texto", active_turn_ids=("turn-1",))

    assert decision.policy is TurnDispatchPolicy.PARALLEL
    assert decision.dependency_turn_ids == ()
    assert decision.reason == "no_structured_dispatch_decision"


def test_turn_dispatch_waits_only_on_model_structured_follow_up():
    model = StructuredDispatchModel(relationship="follow_up")

    decision = route_turn_dispatch_with_context(
        "別の形式にしてください",
        active_turn_ids=("turn-1",),
        active_turn_texts=("https://example.com を .pdf で保存",),
        model_client=model,
    )

    assert decision.policy is TurnDispatchPolicy.WAIT_FOR_ACTIVE
    assert decision.dependency_turn_ids == ("turn-1",)
    assert decision.reason == "model_structured_follow_up"
    request_payload = json.loads(model.calls[0]["messages"][0]["content"][0]["text"])
    assert request_payload["active_requests"][0]["user_request"] == "https://example.com を .pdf で保存"
    assert request_payload["allowed_effects"] == ["continue", "revise", "interrupt", "background_follow_up"]


def test_new_related_result_keeps_typed_parent_without_continuing_its_goal():
    model = StructuredDispatchModel(relationship="follow_up", effect="background_follow_up",
                                    background_reference="同じような別の展示")
    decision = route_turn_dispatch_with_context(
        "同じような別の展示も探して。",
        active_turn_ids=("turn-1",),
        active_turn_texts=("この展示はまだ開催されていますか？",),
        model_client=model,
    )
    assert decision.disposition.value == "background_follow_up"
    assert decision.dependency_turn_ids == ("turn-1",)
    assert decision.reason == "model_structured_background_follow_up"
    assert len(model.calls) == 1


def test_turn_dispatch_does_not_attach_generic_compact_reply_without_structured_evidence():
    model = StructuredDispatchModel(relationship="follow_up", target_is_explicit=False)

    decision = route_turn_dispatch_with_context(
        "d'accord",
        active_turn_ids=("turn-1",),
        active_turn_texts=("vérifie mes emails",),
        active_turn_followup_evidence=False,
        model_client=model,
    )

    assert decision.policy is TurnDispatchPolicy.PARALLEL
    assert decision.dependency_turn_ids == ()
    assert decision.reason == "ambiguous_dispatch_target"
    assert decision.clarification_targets
    assert len(model.calls) == 1


def test_turn_dispatch_accepts_validated_semantic_target_against_active_runtime_request():
    model = StructuredDispatchModel(relationship="follow_up", target_index=0, target_is_explicit=True)

    decision = route_turn_dispatch_with_context(
        "regenerate the attached report with the revised section",
        active_turn_ids=("turn-1",),
        active_turn_texts=("create a self-contained report artifact",),
        active_turn_followup_evidence=False,
        model_client=model,
    )

    assert decision.policy is TurnDispatchPolicy.WAIT_FOR_ACTIVE
    assert decision.dependency_turn_ids == ("turn-1",)
    assert decision.reason == "model_structured_follow_up"
    request_payload = json.loads(model.calls[0]["messages"][0]["content"][0]["text"])
    assert "target_is_explicit" in model.calls[0]["system"]
    assert request_payload["active_requests"][0]["user_request"] == "create a self-contained report artifact"


@pytest.mark.parametrize("message", ["Find me the best one on amazon", "Busca el mejor en esa tienda", "その店で一番いいものを探して"])
def test_plain_semantic_followup_links_without_url_filename_or_attachment(message):
    model = StructuredDispatchModel(relationship="follow_up", target_index=0, target_is_explicit=True)
    decision = route_turn_dispatch_with_context(
        message,
        active_turn_ids=("lookup",),
        active_turn_texts=("Is this on amazon?",),
        active_turn_followup_evidence=False,
        model_client=model,
    )
    assert decision.dependency_turn_ids == ("lookup",)
    assert decision.disposition.value == "continue"
    assert len(model.calls) == 1


@pytest.mark.parametrize("target,explicit,effect", [(None, True, "continue"), (False, True, "continue"), ("0", True, "continue"), (0, "false", "continue"), (0, True, "invalid")])
def test_plain_followup_rejects_missing_or_malformed_structured_target(target, explicit, effect):
    model = StructuredDispatchModel(relationship="follow_up", target_index=target, target_is_explicit=explicit, effect=effect)
    decision = route_turn_dispatch_with_context(
        "opaque continuation",
        active_turn_ids=("lookup",),
        active_turn_texts=("opaque active request",),
        active_turn_followup_evidence=False,
        model_client=model,
    )
    assert decision.dependency_turn_ids == ()
    assert decision.policy is TurnDispatchPolicy.PARALLEL


def test_turn_dispatch_missing_model_decision_asks_instead_of_guessing_single_target():
    class EmptyStructuredDispatchModel:
        def __init__(self) -> None:
            self.calls: list[dict[str, object]] = []

        def create(self, **kwargs):
            self.calls.append(kwargs)
            return {"content": [{"type": "text", "text": ""}]}

    model = EmptyStructuredDispatchModel()

    decision = route_turn_dispatch_with_context(
        "opaque artifact revision request",
        active_turn_ids=("turn-1",),
        active_turn_texts=("structured artifact work",),
        active_turn_followup_evidence=True,
        model_client=model,
    )

    assert decision.policy is TurnDispatchPolicy.PARALLEL
    assert decision.dependency_turn_ids == ()
    assert decision.reason == "ambiguous_dispatch_target"
    assert decision.clarification_targets
    assert len(model.calls) == 1


def test_turn_dispatch_existing_artifact_does_not_resolve_unanchored_message():
    class EmptyStructuredDispatchModel:
        def create(self, **_kwargs):
            return {"content": [{"type": "text", "text": ""}]}

    decision = route_turn_dispatch_with_context(
        "opaque compact continuation",
        active_turn_ids=("turn-1",),
        active_turn_texts=("create a file named stage_active_related_followup.html",),
        active_turn_followup_evidence=False,
        model_client=EmptyStructuredDispatchModel(),
    )

    assert decision.policy is TurnDispatchPolicy.PARALLEL
    assert decision.dependency_turn_ids == ()
    assert decision.reason == "ambiguous_dispatch_target"
    assert decision.clarification_targets


def test_turn_dispatch_targets_model_selected_active_turn_among_parallel_requests():
    model = StructuredDispatchModel(relationship="follow_up", target_index=0)

    decision = route_turn_dispatch_with_context(
        "¿Eso requiere atención ahora?",
        active_turn_ids=("email-request", "market-report-request"),
        active_turn_texts=("メールの新着を確認する", "informe bursátil posterior al cierre"),
        model_client=model,
    )

    assert decision.policy is TurnDispatchPolicy.WAIT_FOR_ACTIVE
    assert decision.dependency_turn_ids == ("email-request",)
    assert decision.target_active_turn_index == 0
    assert decision.reason == "model_structured_follow_up"
    request_payload = json.loads(model.calls[0]["messages"][0]["content"][0]["text"])
    assert request_payload["allowed_target_indexes"] == [0, 1]


def test_turn_dispatch_can_target_later_parallel_request_without_latest_assumption():
    model = StructuredDispatchModel(relationship="follow_up", target_index=1)

    decision = route_turn_dispatch_with_context(
        "¿Ese informe terminó?",
        active_turn_ids=("email-request", "market-report-request"),
        active_turn_texts=("メールの新着を確認する", "informe bursátil posterior al cierre"),
        model_client=model,
    )

    assert decision.policy is TurnDispatchPolicy.WAIT_FOR_ACTIVE
    assert decision.dependency_turn_ids == ("market-report-request",)
    assert decision.target_active_turn_index == 1
    assert decision.reason == "model_structured_follow_up"


def test_turn_dispatch_asks_when_parallel_follow_up_has_no_structured_target():
    model = StructuredDispatchModel(relationship="follow_up", target_index=None, target_is_explicit=False)

    decision = route_turn_dispatch_with_context(
        "¿Eso requiere atención ahora?",
        active_turn_ids=("email-request", "market-report-request"),
        active_turn_texts=("メールの新着を確認する", "informe bursátil posterior al cierre"),
        model_client=model,
    )

    assert decision.policy is TurnDispatchPolicy.PARALLEL
    assert decision.dependency_turn_ids == ()
    assert decision.reason == "ambiguous_dispatch_target"
    assert decision.clarification_targets


def test_turn_dispatch_fails_open_when_model_targets_unlisted_active_index():
    model = StructuredDispatchModel(relationship="follow_up", target_index=9)

    decision = route_turn_dispatch_with_context(
        "¿Eso requiere atención ahora?",
        active_turn_ids=("email-request", "market-report-request"),
        active_turn_texts=("メールの新着を確認する", "informe bursátil posterior al cierre"),
        model_client=model,
    )

    assert decision.policy is TurnDispatchPolicy.PARALLEL
    assert decision.dependency_turn_ids == ()
    assert decision.reason == "ambiguous_dispatch_target"
    assert decision.clarification_targets


def test_turn_dispatch_marks_model_structured_revision():
    model = StructuredDispatchModel(relationship="follow_up", effect="revise")

    decision = route_turn_dispatch_with_context(
        "別の形式にしてください",
        active_turn_ids=("turn-1",),
        active_turn_texts=("https://example.com を .pdf で保存",),
        model_client=model,
    )

    assert decision.policy is TurnDispatchPolicy.WAIT_FOR_ACTIVE
    assert decision.dependency_turn_ids == ("turn-1",)
    assert decision.disposition is ConversationTurnDisposition.REVISE
    assert decision.reason == "model_structured_revision"


def test_turn_dispatch_runs_parallel_on_model_structured_separate_request():
    model = StructuredDispatchModel(relationship="separate")

    decision = route_turn_dispatch_with_context(
        "mañana tiempo 10024",
        active_turn_ids=("turn-1",),
        active_turn_texts=("https://example.com を .pdf で保存",),
        model_client=model,
    )

    assert decision.policy is TurnDispatchPolicy.PARALLEL
    assert decision.dependency_turn_ids == ()
    assert decision.reason == "model_structured_separate"
    assert decision.work_ack_recommended is False


def test_turn_dispatch_ignores_model_work_ack_prediction_for_separate_turns():
    work_model = StructuredDispatchModel(relationship="separate", work_ack_recommended=True)
    chatter_model = StructuredDispatchModel(relationship="separate", work_ack_recommended=False)

    work_decision = route_turn_dispatch_with_context(
        "¿Cuál es el clima ahora?",
        active_turn_ids=("turn-1",),
        active_turn_texts=("https://example.com を .pdf で保存",),
        model_client=work_model,
    )
    chatter_decision = route_turn_dispatch_with_context(
        "hola, ¿cómo estás?",
        active_turn_ids=("turn-1",),
        active_turn_texts=("https://example.com を .pdf で保存",),
        model_client=chatter_model,
    )

    assert work_decision.policy is TurnDispatchPolicy.PARALLEL
    assert work_decision.reason == "model_structured_separate"
    assert work_decision.work_ack_recommended is False
    assert chatter_decision.policy is TurnDispatchPolicy.PARALLEL
    assert chatter_decision.reason == "model_structured_separate"
    assert chatter_decision.work_ack_recommended is False


def test_turn_dispatch_ignores_conjunction_like_text_without_structured_model_follow_up():
    decision = route_turn_dispatch(
        "build the spreadsheet and send a note when the uploaded .xlsx is ready",
        active_turn_ids=("turn-1",),
    )

    assert decision.policy is TurnDispatchPolicy.PARALLEL
    assert decision.dependency_turn_ids == ()
    assert decision.reason == "no_structured_dispatch_decision"


@pytest.mark.asyncio
async def test_turn_dispatch_tracker_serializes_same_conversation_from_structured_model_decision():
    tracker = AsyncTurnDispatchTracker()
    first_continue = asyncio.Event()
    first_started = asyncio.Event()
    second_started = asyncio.Event()
    model = StructuredDispatchModel(relationship="follow_up")

    async def first_turn():
        registration = await tracker.register("telegram:1", "https://example.com を .pdf で保存", turn_id="first")
        async with registration:
            first_started.set()
            await first_continue.wait()

    async def second_turn():
        await first_started.wait()
        registration = await tracker.register(
            "telegram:1",
            "別の形式にしてください",
            turn_id="second",
            model_client=model,
            active_turn_followup_evidence=True,
        )
        assert registration.decision.policy is TurnDispatchPolicy.WAIT_FOR_ACTIVE
        async with registration:
            second_started.set()

    first_task = asyncio.create_task(first_turn())
    second_task = asyncio.create_task(second_turn())
    await first_started.wait()
    await asyncio.sleep(0)

    assert not second_started.is_set()

    first_continue.set()
    await asyncio.wait_for(asyncio.gather(first_task, second_task), timeout=1)
    assert second_started.is_set()


@pytest.mark.asyncio
async def test_turn_dispatch_tracker_marks_revised_active_turn_superseded():
    tracker = AsyncTurnDispatchTracker()
    first_continue = asyncio.Event()
    first_started = asyncio.Event()
    first_superseded = asyncio.Event()
    second_started = asyncio.Event()
    model = StructuredDispatchModel(relationship="follow_up", effect="revise")

    async def first_turn():
        registration = await tracker.register("telegram:1", "https://example.com を .pdf で保存", turn_id="first")
        async with registration:
            first_started.set()
            while not await registration.is_superseded():
                await asyncio.sleep(0)
            first_superseded.set()
            await first_continue.wait()

    async def second_turn():
        await first_started.wait()
        registration = await tracker.register(
            "telegram:1",
            "別の形式にしてください",
            turn_id="second",
            model_client=model,
            active_turn_followup_evidence=True,
        )
        assert registration.decision.disposition is ConversationTurnDisposition.REVISE
        async with registration:
            second_started.set()

    first_task = asyncio.create_task(first_turn())
    second_task = asyncio.create_task(second_turn())
    await first_started.wait()
    await asyncio.wait_for(first_superseded.wait(), timeout=1)
    assert not second_started.is_set()

    first_continue.set()
    await asyncio.wait_for(asyncio.gather(first_task, second_task), timeout=1)
    assert second_started.is_set()


@pytest.mark.asyncio
async def test_turn_dispatch_tracker_runs_separate_structured_request_in_parallel():
    tracker = AsyncTurnDispatchTracker()
    first_continue = asyncio.Event()
    first_started = asyncio.Event()
    second_started = asyncio.Event()
    model = StructuredDispatchModel(relationship="separate")

    async def first_turn():
        registration = await tracker.register("telegram:1", "https://example.com を .pdf で保存", turn_id="first")
        async with registration:
            first_started.set()
            await first_continue.wait()

    async def second_turn():
        await first_started.wait()
        registration = await tracker.register(
            "telegram:1",
            "mañana tiempo 10024",
            turn_id="second",
            model_client=model,
            active_turn_followup_evidence=True,
        )
        assert registration.decision.policy is TurnDispatchPolicy.PARALLEL
        async with registration:
            second_started.set()

    first_task = asyncio.create_task(first_turn())
    second_task = asyncio.create_task(second_turn())
    await first_started.wait()
    await asyncio.wait_for(second_started.wait(), timeout=1)

    first_continue.set()
    await asyncio.wait_for(asyncio.gather(first_task, second_task), timeout=1)


@pytest.mark.asyncio
async def test_turn_dispatch_tracker_uses_structured_model_for_active_followup():
    tracker = AsyncTurnDispatchTracker()
    first_continue = asyncio.Event()
    first_started = asyncio.Event()
    second_started = asyncio.Event()
    model = StructuredDispatchModel(relationship="follow_up", target_is_explicit=True)

    async def first_turn():
        registration = await tracker.register("telegram:1", "メールの新着を確認する", turn_id="first")
        async with registration:
            first_started.set()
            await first_continue.wait()

    async def second_turn():
        await first_started.wait()
        registration = await tracker.register(
            "telegram:1",
            "regenerate the report with the updated attachment",
            turn_id="second",
            model_client=model,
            active_turn_followup_evidence=True,
        )
        assert registration.decision.policy is TurnDispatchPolicy.WAIT_FOR_ACTIVE
        assert registration.decision.reason == "model_structured_follow_up"
        second_started.set()
        async with registration:
            pass

    first_task = asyncio.create_task(first_turn())
    second_task = asyncio.create_task(second_turn())
    await first_started.wait()
    await asyncio.wait_for(second_started.wait(), timeout=1)

    first_continue.set()
    await asyncio.wait_for(asyncio.gather(first_task, second_task), timeout=1)
    assert len(model.calls) == 1


@pytest.mark.parametrize("message", ["Update that with the new requirements", "その条件に変更して", "Cámbialo con esos requisitos"])
def test_reasoning_budget_preserves_complete_structured_followup(message):
    class BudgetedModel(StructuredDispatchModel):
        def create(self, **kwargs):
            if kwargs.get("max_tokens", 0) < 512:
                self.calls.append(kwargs)
                return {"completion": {"status": "incomplete", "reason": "max_output_tokens"},
                        "content": [{"type": "text", "text": '{"relationship":"follow_up",'}]}
            return super().create(**kwargs)
    model = BudgetedModel(relationship="follow_up", target_index=0, target_is_explicit=True, effect="revise")
    result = route_turn_dispatch_with_context(message, active_turn_ids=("current",),
        active_turn_texts=("Compare current listings",), active_turn_followup_evidence=False, model_client=model)
    assert result.disposition is ConversationTurnDisposition.REVISE
    assert result.dependency_turn_ids == ("current",)
    assert len(model.calls) == 1
    idle = route_turn_dispatch_with_context(message, active_turn_ids=(), active_turn_texts=(), model_client=model)
    assert idle.dependency_turn_ids == ()
    assert len(model.calls) == 1, "Idle turns must not enter the relationship classifier"



@pytest.mark.parametrize("message,reference,linked", [
    ("can i mix ant or all of those", "any or all of those", True),
    ("¿puedo mezlar todos esos?", "mezclar todos esos", True),
    ("それを全部まぜてもいいですか", "それを全部混ぜてもいいですか", True),
    ("Find a vegan restaurant near the old theatre in short order, please", "those", False),
    ("Is room 14 free as wel?", "Is room 14 free as well", True),
    ("Is room 14 free as wel?", "Is room 12 free as well", False),
    ("Find a vegan restaurant near me", "the earlier booking", False)])
def test_a_reference_with_a_corrected_typo_keeps_the_named_target(message, reference, linked):
    for named in (True, False):
        model = StructuredDispatchModel(relationship="follow_up", effect="background_follow_up", target_index=0,
                                        target_is_explicit=named, background_reference=reference)
        decision = route_turn_dispatch_with_context(message, active_turn_ids=("earlier",),
            active_turn_texts=("Which teas help you sleep?",), model_client=model)
        assert bool(decision.dependency_turn_ids) is (linked and named)


@pytest.mark.parametrize("reference", [None, "", "以前の予約"])
def test_unanchored_background_request_runs_independently_when_reference_is_missing_or_invented(reference):
    model = StructuredDispatchModel(relationship="follow_up", effect="background_follow_up",
                                    background_reference=reference)
    decision = route_turn_dispatch_with_context(
        "近くの完全菜食レストランを探してください。",
        active_turn_ids=("turn-1",), active_turn_texts=("以前の予約を確認してください。",), model_client=model,
    )
    assert decision.disposition is ConversationTurnDisposition.INDEPENDENT
    assert not decision.dependency_turn_ids
    assert len(model.calls) == 1




@given(st.sampled_from(["telegram", "slack", "discord", "web"]), st.integers(1, 4),
       st.sampled_from(["current", "menu", "stale", "other_workspace", "retired", "no_read"]))
def test_recent_dispatch_uses_latest_turn_and_one_label_per_branch(surface, count, case):
    from datetime import UTC, datetime, timedelta
    from types import SimpleNamespace
    from unittest.mock import patch
    from nullion.turn_dispatch_choices import completed_browser_dispatch_candidates, dispatch_candidates

    conversation = f"{surface}:123"
    now = datetime.now(UTC)
    branches, turns, events = {}, {}, []

    def record(identity, branch, label, *, read=False, reason=None):
        branches.setdefault(branch, SimpleNamespace(created_from_turn_id=identity, status="active"))
        turns[identity] = SimpleNamespace(turn_id=identity, branch_id=branch, conversation_id=conversation,
                                          disposition_reason=reason, user_message=label, parent_turn_id=None,
                                          disposition="background_follow_up", status="completed")
        events.append(dict(turn_id=identity, created_at=now.isoformat(), workspace_id="a",
                           tool_results=[dict(tool_name="browser_read_pages", status="completed")] if read else []))

    for i in range(count):
        record(str(i), "b", str(i) if i else "展覧会", read=case != "no_read")
        if case == "stale":
            events[-1]["created_at"] = (now - timedelta(seconds=601)).isoformat()
        if case == "other_workspace":
            events[-1]["workspace_id"] = "b"
    if case == "retired":
        branches["b"].status = "cancelled"
    record("q", "c", "قائمة")
    parent = str(count - 1)
    turns["q"].parent_turn_id = parent
    events[-1]["assistant_reply"] = "فرع"
    events[-2]["assistant_reply"] = "根"
    if case == "menu":
        record("m", "d", "?", reason="dispatch:dispatch_target_clarification")
    store = SimpleNamespace(get_conversation_turn=turns.get, get_conversation_branch=branches.get,
        list_recent_conversation_events_after_reset=lambda *args, **kwargs: events[-kwargs["limit"]:])
    with patch("nullion.connections.workspace_id_for_principal", return_value="a"):
        result = completed_browser_dispatch_candidates(store, conversation, now=now)
    from nullion.turn_dispatch_choices import dispatch_candidate_contexts
    contexts = dispatch_candidate_contexts(store, conversation, (parent, "q"), ())
    assert [row["last_reply"] for row in contexts] == ["根", "فرع"]
    turns["q"].parent_turn_id = "absent"
    turns["absent"] = SimpleNamespace(branch_id="b")
    assert not dispatch_candidate_contexts(store, conversation, ("absent",), ())[0]["last_reply"]
    if case in {"current", "menu"}:
        assert result == (("q", str(count-1)), ("قائمة", "展覧会"))
    else:
        assert result == ((), ())
    assert dispatch_candidates(store, conversation, (str(count-1),), ("展覧会",)) == (
        (str(count-1), "q"), ("展覧会", "قائمة"))
