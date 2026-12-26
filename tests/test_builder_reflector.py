from datetime import UTC, datetime

from nullion.builder_observer import PatternSignal, TaskCategory, TurnOutcome, extract_turn_signal, detect_patterns
from nullion.builder_reflector import reflect_on_pattern, reflect_on_turn


class ExplodingModel:
    def create(self, **kwargs):
        raise AssertionError("Builder reflector must not call the model")


def test_turn_reflection_requires_two_distinct_tools():
    signal = extract_turn_signal(
        signal_id="sig-1",
        user_message="check weather",
        assistant_reply="Forecast.",
        tool_names=["web_search", "web_search"],
        tool_error_count=0,
        outcome=TurnOutcome.SUCCESS,
        conversation_id="web:test",
    )

    result = reflect_on_turn(
        model_client=ExplodingModel(),
        user_message="check weather",
        assistant_reply="Forecast.",
        turn_signal=signal,
    )

    assert not result.should_propose
    assert result.proposal is None


def test_pattern_reflection_requires_two_distinct_tools():
    pattern = PatternSignal(
        pattern_id="pattern-web-search",
        tool_sequence=("web_search",),
        category=TaskCategory.SEARCH,
        occurrence_count=3,
        first_seen_at=datetime(2026, 5, 2, tzinfo=UTC),
        last_seen_at=datetime(2026, 5, 2, tzinfo=UTC),
        example_user_messages=("weather tomorrow",),
        confidence=0.9,
    )

    result = reflect_on_pattern(model_client=ExplodingModel(), pattern=pattern)

    assert not result.should_propose
    assert result.proposal is None


def test_pattern_detector_ignores_single_tool_sequences():
    signals = [
        extract_turn_signal(
            signal_id=f"sig-{index}",
            user_message=f"weather {index}",
            assistant_reply="Forecast.",
            tool_names=["web_search"],
            tool_error_count=0,
            outcome=TurnOutcome.SUCCESS,
            conversation_id="web:test",
            recorded_at=datetime(2026, 5, 2, index, tzinfo=UTC),
        )
        for index in range(1, 4)
    ]

    assert detect_patterns(signals) == []


def test_browser_skill_binds_model_selected_id_to_completed_source_receipt():
    from nullion.builder_reflector import browser_skill_evidence
    from nullion.tools import ToolResult

    safe = "https://booking.example.test/service/42"
    pages = [
        {"page_url": safe, "status": "completed"},
        {"page_url": "https://booking.example.test/service/99", "status": "failed"},
        {"page_url": "https://booking.example.test/service/42?session=private", "status": "completed"},
        {"page_url": "https://localhost/service/42", "status": "completed"},
        {"page_url": "https://booking.example.test/login", "status": "completed"},
        {"page_url": "https://booking.example.test/retained", "status": "completed", "reused_from": "old"},
    ]
    for page in pages:
        page.update({"requested_url": page["page_url"], "read_kind": "text"})
    receipts = [
        ToolResult("read", "browser_read_pages", "completed", {"result_kind": "browser_page_collection", "pages": pages}),
        ToolResult("click", "browser_click_element", "completed", {"clicked": {"role": "button", "name": "Ari"}}),
    ]
    evidence = browser_skill_evidence(receipts)
    assert evidence.sources == (safe,)
    assert evidence.controls == ({"role": "button", "name": "Ari"},)
    signal = extract_turn_signal(signal_id="repeat", user_message="Welche Termine sind frei?",
                                 assistant_reply="16:10", tool_names=[r.tool_name for r in receipts],
                                 tool_error_count=0, outcome=TurnOutcome.SUCCESS, conversation_id="web:test")

    class Model:
        selected_id = 2

        def create(self, **kwargs):
            import json

            return {"content": [{"type": "text", "text": json.dumps({
                "should_propose": True, "title": "Termine", "trigger": "Freie Termine mit Ari",
                "steps": ["Wähle Ari."], "browser_start_id": self.selected_id,
            })}]}

    model = Model()
    kwargs = {"model_client": model, "user_message": signal.user_message, "assistant_reply": "16:10",
              "turn_signal": signal, "browser_evidence": evidence, "browser_owner": "workspace:one"}
    assert reflect_on_turn(**kwargs).proposal is None
    model.selected_id = 1
    proposal = reflect_on_turn(**kwargs).proposal
    assert proposal.browser_source.start_url == safe
    assert proposal.browser_source.owner == "workspace:one"


def test_browser_skill_learns_from_successful_text_read_after_a_failed_control():
    from nullion.builder_reflector import browser_skill_evidence
    from nullion.tools import ToolResult

    url = "https://booking.example.test/service/42"
    receipts = [
        ToolResult("page", "browser_read_pages", "completed", {"result_kind": "browser_page_collection", "pages": [
            {"page_url": url, "requested_url": url, "status": "completed", "read_kind": "text"},
        ], "documents": [{"url": url, "text": "", "atomic_text_capture": True}]}),
        ToolResult("click", "browser_click_element", "failed", {"clicked": {"text": "Ari"}}),
        ToolResult("text", "browser_extract_text", "completed", {"page_url": url, "text": "Ari"}),
    ]
    evidence = browser_skill_evidence(receipts)
    assert evidence.reusable
    assert evidence.sources == (url,)
    assert evidence.controls == ()
    assert evidence.reads == ("browser_extract_text",)
    assert not browser_skill_evidence(receipts[:2]).reusable
