"""Mail, files and memory have no web address. What was read there is the source, and its links may be given."""
import pytest

from nullion.request_outcomes import (
    answers_with_read_links, apply_research_answer, apply_scope, ground_research_links, is_page_read, register_excerpt_reference,
)
from nullion.tools import ToolResult
from nullion.workflow_recovery import WorkflowCheckpoint

LINK = "https://shop.test/angebot?id=7&t=abc"
TEXT = "Gutschein 5 €, gültig bis 3. Januar"


def mail(key="m1", link=LINK):
    return ToolResult(key, "email_read", "completed", {
        "id": key, "evidence_scope": {"kind": "email_message"},
        "message": {"id": key, "subject": "クーポン", "body": TEXT, "links": [{"url": link, "text": "Einlösen"}]}})


def record(tool):
    return {"email_read": mail(), "file_read": ToolResult("f1", "file_read", "completed", {"content": f"{TEXT}\n{LINK}"}),
            "memory_search": ToolResult("s1", "memory_search", "completed", {"memories": [{"text": f"{TEXT} {LINK}"}]})}[tool]


POINTERS = {"email_read": "/message/body", "file_read": "/content", "memory_search": "/memories/0/text"}


def asked():
    checkpoint = WorkflowCheckpoint("w", "c", "g")
    checkpoint.outcomes = apply_scope({}, {"required_outcomes": [
        {"id": "links", "kind": "source_link", "description": "メールのリンク"}]}, [])
    return checkpoint


@pytest.mark.parametrize("tool", POINTERS)
def test_a_source_without_an_address_is_proven_by_what_was_read(tool):
    read, checkpoint = record(tool), asked()
    reference = register_excerpt_reference(read, POINTERS[tool], 0, TEXT)
    answer = apply_research_answer(
        {"answer": f"{TEXT}: {LINK}", "outcome_updates": [
            {"id": "links", "status": "verified", "evidence": [{"evidence_ref": reference}]}]},
        checkpoint, [read], None, lambda _: True)
    assert checkpoint.outcomes["links"]["status"] == "verified"
    assert TEXT in answer and LINK in answer


def test_a_passage_that_was_not_read_proves_nothing():
    checkpoint = asked()
    with pytest.raises(ValueError):
        apply_scope(checkpoint.outcomes, {"outcome_updates": [{"id": "links", "status": "verified", "evidence": [
            {"invocation_id": "m1", "json_pointer": "/message/body", "value": "Gutschein 50 €"}]}]}, [mail()])


@pytest.mark.parametrize("pointer,value", [("/count", 0), ("/matches", []), ("/note", " ")])
def test_an_empty_search_names_no_source(pointer, value):
    empty = ToolResult("s1", "memory_search", "completed", {"count": 0, "matches": [], "note": " "})
    with pytest.raises(ValueError):
        apply_scope(asked().outcomes, {"outcome_updates": [{"id": "links", "status": "verified", "evidence": [
            {"invocation_id": "s1", "json_pointer": pointer, "value": value}]}]}, [empty])


def test_a_saved_chat_is_no_proof_beside_other_sources():
    chat = ToolResult("h1", "chat_history_search", "completed", {"matches": [{"assistant_reply": f"{TEXT} {LINK}"}]})
    with pytest.raises(ValueError):
        apply_scope(asked().outcomes, {"outcome_updates": [{"id": "links", "status": "verified", "evidence": [
            {"invocation_id": "h1", "json_pointer": "/matches/0/assistant_reply", "value": f"{TEXT} {LINK}"}]}]}, [chat])


def test_an_open_answer_stays_only_with_a_link_that_was_read():
    empty = ToolResult("s1", "email_search", "completed", {"result_count": 0, "results": []})
    weather = ToolResult("w1", "weather_forecast", "completed", {"summary": "雨"})
    reminder = ToolResult("r1", "set_reminder", "completed", {"id": "r1"})
    page = ToolResult("p1", "web_search", "completed", {"results": []})
    assert answers_with_read_links(f"{TEXT}: {LINK}", [mail()])
    assert not answers_with_read_links(TEXT, [mail()])
    assert not answers_with_read_links(f"{TEXT}: {LINK}", [mail(), page])
    for result in (empty, weather, reminder):
        assert not answers_with_read_links(f"{TEXT}: {LINK}", [result])


def test_a_web_page_still_needs_its_exact_address():
    page = ToolResult("p1", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [{"url": "https://shop.test/", "text": TEXT}],
        "pages": [{"status": "completed", "read_kind": "text", "page_url": "https://shop.test/"}]})
    checkpoint = asked()
    for results in ([page], [mail(), page]):
        with pytest.raises(ValueError, match="exact URL of the page actually read"):
            apply_scope(checkpoint.outcomes, {"outcome_updates": [{"id": "links", "status": "verified", "evidence": [
                {"invocation_id": "p1", "json_pointer": "/documents/0/text", "value": TEXT}]}]}, results)


def test_only_a_link_that_stands_in_the_record_is_given():
    made_up = "https://shop.test/angebot"
    shown = ground_research_links(f"A: {LINK}\nB: {made_up}", [mail()], lambda _: True)
    assert LINK in shown and made_up not in shown.replace(LINK, "")
    assert ground_research_links(f"A: {LINK}", [], lambda _: True).count("http") == 0


@pytest.mark.parametrize("end,kept", [("...", False), ("…", False), (".", True), (", danke", True)])
def test_an_address_cut_in_the_record_is_not_given(end, kept):
    read = ToolResult("f1", "file_read", "completed", {"content": f"{TEXT} https://shop.test/abc{end}"})
    assert ("https://shop.test/abc" in ground_research_links("A: https://shop.test/abc", [read], lambda _: True)) is kept


def test_a_command_or_a_page_is_no_record_without_an_address():
    assert is_page_read(ToolResult("t", "terminal_exec", "completed", {"stdout": TEXT}))
    assert is_page_read(ToolResult("s", "web_search", "completed", {"results": []}))
    assert not is_page_read(mail())
