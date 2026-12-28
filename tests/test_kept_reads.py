"""A follow-up gets the whole pages of the answer before it, and only those."""
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from nullion.conversation_runtime import ConversationTurn, ConversationTurnDisposition as Disposition
from nullion.kept_reads import KeptReads, time_to_keep

CID, ROW = "web:kept", "Kinder bis 18 frei"


def test_an_owner_only_gets_its_own_source_and_never_the_same_object():
    kept, source = KeptReads(), {"text": "資料"}
    assert kept.keep("a", ("t", 0), source, 60)
    source["text"] = "changed"
    kept.find("a", ("t", 0))["text"] = "changed too"
    assert kept.find("a", ("t", 0)) == {"text": "資料"}
    assert kept.find("b", ("t", 0)) is None and kept.find("a", ("t", 1)) is None
    assert not kept.keep("", ("t", 0), source, 60)


def test_old_and_unused_sources_go_and_one_huge_source_pushes_nothing_out():
    now = [0]
    kept = KeptReads(max_chars=100, max_source_chars=60, timer=lambda: now[0])
    page = {"text": "x" * 30}
    for name in "abc":
        assert kept.keep(name, 0, page, 10 if name == "a" else 20)
        kept.find("a", 0)
    assert [name for name in "abc" if kept.find(name, 0)] == ["a", "c"]
    assert not kept.keep("d", 0, {"text": "x" * 80}, 20) and kept.find("a", 0)
    now[0] = 11
    assert kept.find("a", 0) is None and kept.find("c", 0)


@pytest.mark.parametrize("pages, minutes", [
    ([{"structured_metadata": [{"label": "Price", "value": "USD 5"}, {"label": "Publication date", "value": "2026-12-01"}]}], 10),
    ([{"structured_metadata": [{"label": "Publication date", "value": "2026-12-01"}]}], 30),
    ([{"text": "Preis 5 €"}], 360),
    ([{"pdf_pages": 4}], 4320),
    ([{"pdf_pages": 4}, {"text": "α"}], 360),
    ([], 360),
])
def test_the_kind_of_page_says_how_long_it_stays(pages, minutes):
    assert time_to_keep({"documents": pages}) == minutes * 60


@pytest.fixture
def follow_up(tmp_path, monkeypatch):
    """Save an answer that read one long page, then ask on."""
    from nullion import kept_reads, chat_operator, web_app
    from nullion.connections import workspace_id_for_principal
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.turn_context_policy import TurnToolScopeDecision

    monkeypatch.setattr(kept_reads, "kept_reads", KeptReads())
    runtime, base = bootstrap_persistent_runtime(tmp_path / "runtime.db"), ToolRegistry()
    base.register(ToolSpec("browser_read_pages", "Read public pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
                           capability_tags=("web",)), lambda _: None)
    page = {"url": "https://museum.example/preise", "capture_id": "c1", "text": "Erwachsene 22 " * 1500 + ROW, "links": []}
    read = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [page],
        "pages": [{"status": "completed", "page_url": page["url"], "capture_id": "c1"}],
        "source_record_collections": [{"path": ["documents"], "identity_fields": ["url"]}]})

    def ask(surface="chat", change=lambda event: None):
        turn = ConversationTurn("first", CID, "b", None, Disposition.INDEPENDENT, "α", "completed", datetime.now(timezone.utc))
        runtime.store.add_conversation_turn(turn)
        if surface == "web":
            web_app._remember_web_chat_turn(runtime, conversation_id=CID, conversation_turn_id="first", user_message="α",
                                            assistant_reply="22", tool_results=[read], schedule_checkpoint=False)
        else:
            chat_operator._remember_chat_turn(runtime, chat_id=None, conversation_id=CID, user_message="α",
                                              assistant_reply="22", conversation_turn_id="first", tool_results=[read])
        [event] = runtime.store.list_recent_conversation_events_after_reset(CID, event_type="conversation.chat_turn", limit=5)
        assert event["workspace_id"] == workspace_id_for_principal(CID) and ROW not in str(event)
        change(event)
        linked = SimpleNamespace(turn=ConversationTurn("next", CID, "b", "first", Disposition.CONTINUE, "β", "running",
                                                       datetime.now(timezone.utc)))
        registry = SimpleNamespace(turn_tool_scope_decision=TurnToolScopeDecision(valid=False))
        return chat_operator._registry_with_inflight_revision_evidence(
            registry, runtime=runtime, conversation_id=CID, principal_id=CID, decision=None, base_registry=base,
            conversation_result=linked, retained_reference_available=True).turn_continuation_evidence

    return ask


@pytest.mark.parametrize("surface", ["chat", "web"])
def test_a_follow_up_gets_the_whole_page_with_the_time_it_was_read(follow_up, surface):
    evidence = follow_up(surface)
    [read] = evidence.tool_results
    [record] = evidence.retained_read_context["records"].values()
    assert read.output["documents"][0]["text"].endswith(ROW)
    assert record["observed_at"] and "saved_in_part" not in record
    from nullion.agent_turn.context import _continuation_model_evidence_message
    assert len(str(_continuation_model_evidence_message([read], provenance=evidence.retained_read_context))) < 30_000


def test_after_a_restart_the_saved_piece_is_marked_as_a_part(follow_up, monkeypatch):
    from nullion import kept_reads

    evidence = follow_up(change=lambda event: monkeypatch.setattr(kept_reads, "kept_reads", KeptReads()))
    [record] = evidence.retained_read_context["records"].values()
    assert ROW not in str(evidence.tool_results[0].output) and record["saved_in_part"] is True


@pytest.mark.parametrize("change, capture, whole", [
    ({}, "c1", True), ({"capture_id": "c2"}, "c1", False), ({"text": "Geschlossen"}, "c1", False),
    ({"url": "https://museum.example/en"}, "c1", False),
    # A turn that goes on after an approval is saved again under the same key. Often only `pages` names the capture.
    ({}, "c2", False)])
def test_only_the_same_capture_takes_the_place_of_the_saved_piece(monkeypatch, change, capture, whole):
    from nullion import kept_reads
    from nullion.source_context_projection import with_whole_pages

    monkeypatch.setattr(kept_reads, "kept_reads", KeptReads())
    page = {"url": "https://museum.example/preise", "text": "Erwachsene 22 " + ROW,
            **({"capture_id": "c1"} if "capture_id" in change else {})}
    kept_reads.kept_reads.keep(CID, ("first", 0), {"documents": [page], "pages": [{"capture_id": "c1"}]}, 60)
    saved = {"result_kind": "browser_page_collection", "pages": [{"capture_id": capture}], "documents": [
        {**page, "text": "Erwachsene 22", "history_projection": {"text_truncated": True}, **change}]}
    assert (ROW in str(with_whole_pages(CID, "first", 0, saved))) is whole
    assert with_whole_pages("web:other", "first", 0, saved) is saved
