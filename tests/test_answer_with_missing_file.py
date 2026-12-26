"""An answer keeps its text when its file cannot be delivered."""
import pytest
from hypothesis import given, settings, strategies as st

from nullion.messaging_adapters import DeliveryContract, prepare_reply_for_platform_delivery
from nullion.artifact_lifecycle import record_delivery_manifest
from nullion.request_delivery_requirements import record_request_delivery_requirements
from nullion.response_fulfillment_contract import _MISSING_FILE_REPLIES, answer_with_missing_file
from nullion.response_sanitizer import sanitize_user_visible_reply
from nullion.tools import ToolResult

REASON = "I couldn't attach the requested file."
ANSWERS = ["Three parks are open today:\n\n- North Park\n- Lake Park", "今日は三つの公園が開いています。",
           "Trois parcs sont ouverts aujourd'hui."]


@pytest.mark.parametrize("answer", ANSWERS)
@pytest.mark.parametrize("route", ["directive", "contract", "exact"])
def test_the_answer_stays_and_the_reason_follows_once(tmp_path, answer, route):
    missing = tmp_path / "parks.pdf"
    asked = DeliveryContract.attachment_required(source="test", required_attachment_extensions=(".pdf",))
    reply, extra = {
        "directive": (f"{answer}\n\nMEDIA:{missing}", {"delivery_contract": asked}),
        "contract": (answer, {"delivery_contract": asked}),
        "exact": (answer, {"exact_artifact_paths": (str(missing),)}),
    }[route]
    delivery = prepare_reply_for_platform_delivery(reply, principal_id="web:test", **extra)
    assert delivery.attachments == () and delivery.unavailable_attachment_count
    assert delivery.text == f"{answer}\n\n{REASON}"
    assert str(tmp_path) not in delivery.text and "MEDIA:" not in delivery.text


@pytest.mark.parametrize("answer", ["", None, "📎"])
def test_without_an_answer_only_the_reason_is_sent(answer):
    assert answer_with_missing_file(answer, [], default=REASON) == REASON


@pytest.mark.parametrize("notice", [REASON, *_MISSING_FILE_REPLIES])
def test_a_reason_that_is_already_there_is_not_repeated(notice):
    answer = f"Three parks are open.\n\n{notice}"
    assert answer_with_missing_file(answer, [], default=REASON) == answer


def test_a_reviewed_partial_reply_is_the_whole_answer():
    results = [ToolResult("scope", "request_tool_scope", "completed", {})]
    record_request_delivery_requirements(results, "Make a report", [".pdf"], partial_reply="Only the outline is ready.")
    assert answer_with_missing_file("A draft.", results, default=REASON, user_message="Make a report") == \
        "Only the outline is ready."


@settings(max_examples=60, deadline=None)
@given(st.lists(st.text(alphabet="abc дом 公園", min_size=1, max_size=12).filter(str.strip), min_size=1, max_size=4))
def test_no_line_of_the_answer_is_lost(lines):
    answer = "\n\n".join(" ".join(line.split()) for line in lines)
    sent = answer_with_missing_file(answer, [], default=REASON)
    assert sent.startswith(answer) and sent.count(REASON) == 1
    assert answer_with_missing_file(sent, [], default=REASON) == sent


NOTICE = "A prepared file changed before delivery and was withheld."


def made(tmp_path, tool="terminal_exec", *, message, whole):
    """The receipts of a run whose file was withheld."""
    results = [ToolResult("read", tool, "completed", {"results": [{"title": "Parks", "url": "https://parks.test"}]}),
               ToolResult("made", "pdf_create", "completed", {"artifact_path": str(tmp_path / "parks.pdf")})]
    record_delivery_manifest(results, [], candidate_paths=[str(tmp_path / "parks.pdf")], failure_message=message, failure_is_reply=whole)
    return results


@pytest.mark.parametrize("tool", ["web_search", "terminal_exec"])
def test_a_recorded_whole_reply_is_not_sent_twice(tmp_path, tool):
    whole = f"Three parks are open:\n\n1. North Park\n1. Lake Park\n\nSaved in {tmp_path}/parks.pdf\n\nMEDIA:{tmp_path}/parks.pdf\n\n{REASON}"
    results = made(tmp_path, tool, message=whole, whole=True)
    cleaned = sanitize_user_visible_reply(user_message="Parks?", reply=whole, tool_results=results)
    for reply in (whole, cleaned):
        sent = prepare_reply_for_platform_delivery(reply, principal_id="web:test", tool_results=results,
            delivery_contract=DeliveryContract.attachment_required(source="test", required_attachment_extensions=(".pdf",)))
        assert sent.text.count("North Park") == sent.text.count("Lake Park") == sent.text.count(REASON) == 1, sent.text
        assert "MEDIA:" not in sent.text


@pytest.mark.parametrize("tool", ["web_search", "terminal_exec"])
def test_a_short_notice_follows_the_answer_through_every_step(tmp_path, tool):
    results = made(tmp_path, tool, message=NOTICE, whole=False)
    # The end of the turn records the same notice again. It is still only a notice.
    record_delivery_manifest(results, [], failure_message=NOTICE, failure_is_reply=True)
    reply = "Three parks are open today."
    for _ in range(2):
        reply = sanitize_user_visible_reply(user_message="Parks?", reply=reply, tool_results=results)
        reply = prepare_reply_for_platform_delivery(reply, principal_id="web:test", tool_results=results,
            delivery_contract=DeliveryContract.attachment_required(source="test", required_attachment_extensions=(".pdf",))).text
    assert reply == f"Three parks are open today.\n\n{NOTICE}"


def test_a_partial_reply_stays_alone_when_a_client_prepares_it_again(tmp_path):
    results = [ToolResult("scope", "request_tool_scope", "completed", {})]
    record_request_delivery_requirements(results, "Make a report", [".pdf"], partial_reply="Only the outline is ready.")
    sent = prepare_reply_for_platform_delivery("Only the outline is ready.", principal_id="telegram:test", tool_results=results,
        delivery_contract=DeliveryContract.attachment_required(source="test", required_attachment_extensions=(".pdf",)))
    assert sent.text == "Only the outline is ready."


def test_the_reason_from_fulfillment_is_enough():
    results = [ToolResult("make", "pdf_create", "failed", {"reason": "missing_dependency"}, "missing")]
    answer = "Three parks are open.\n\nA required dependency is unavailable. Installation requires approval before retrying."
    assert answer_with_missing_file(answer, results, default=REASON) == answer


def test_a_reason_inside_a_quote_does_not_hide_the_real_one():
    answer = f"The page says: {REASON} It means a lost letter."
    assert answer_with_missing_file(answer, [], default=REASON) == f"{answer}\n\n{REASON}"


@pytest.mark.parametrize("stored", [False, True])
@pytest.mark.parametrize("raw", [
    '<tool_call>{"name": "web_search", "query": "parks"}</tool_call>',
    '{"results": [{"title": "Parks", "url": "https://parks.test"}]}'])
def test_raw_tool_text_is_not_an_answer(tmp_path, raw, stored):
    results = made(tmp_path, message=NOTICE, whole=False)
    if stored:
        results = [{"invocation_id": row.invocation_id, "tool_name": row.tool_name, "status": row.status, "output": row.output, "error": None}
                   for row in results]
    assert answer_with_missing_file(raw, results) == NOTICE
    reply = raw
    for _ in range(2):
        reply = sanitize_user_visible_reply(user_message="Parks?", reply=reply, tool_results=results)
    assert prepare_reply_for_platform_delivery(reply, principal_id="web:test", tool_results=results,
        delivery_contract=DeliveryContract.attachment_required(source="test", required_attachment_extensions=(".pdf",))).text == NOTICE


@pytest.mark.parametrize("names", [["parks.pdf"], ["parks.xyz"], ["parks.pdf", "parks.docx"], [f"{n}.pdf" for n in range(7)]])
def test_our_own_line_about_the_attached_file_goes_with_the_file(tmp_path, names):
    """The texts come from the functions that build them, so a changed sentence shows up here."""
    from nullion.agent_turn.artifacts import _completed_required_artifact_reply
    from nullion.chat_operator import _completed_requested_artifact_reply
    from nullion.messaging_turn_graph import _attachment_summary_for_paths
    from nullion.response_fulfillment_contract import _artifact_package_delivery_reply
    from nullion.response_sanitizer import _artifact_completion_reply_over_drift

    paths = [str(tmp_path / name) for name in names]
    scope = ToolResult("scope", "request_tool_scope", "completed", {"artifact_extensions": sorted({"." + name.split(".")[1] for name in names})})
    created = _artifact_completion_reply_over_drift("", [scope, *(ToolResult(path, "file_write", "completed", {"artifact_path": path}) for path in paths)])
    texts = [_completed_required_artifact_reply(paths), _completed_requested_artifact_reply(tuple(paths)), _attachment_summary_for_paths(paths),
             _artifact_package_delivery_reply(paths), *([created] if created else [])]
    assert created or names != ["parks.pdf"]
    for text in texts:
        assert answer_with_missing_file(text, [], default=REASON) == REASON, text
        assert answer_with_missing_file(f"Three parks are open.\n\n{text}", [], default=REASON) == f"Three parks are open.\n\n{REASON}", text


def test_the_writers_own_list_after_our_file_list_stays():
    from nullion.response_fulfillment_contract import _artifact_package_delivery_reply
    text = _artifact_package_delivery_reply(["/a/parks.pdf", "/a/parks.docx"])
    assert answer_with_missing_file(f"{text}\n\n- North Park\n- Lake Park", [], default=REASON) == f"- North Park\n- Lake Park\n\n{REASON}"
    fetched = "Done — fetched the URL and attached the requested file.\n\nMEDIA:/a/page.html"
    assert answer_with_missing_file(fetched, [], default=REASON) == REASON


def test_the_writers_words_after_our_line_stay():
    text = "Done — attached the requested PDF. It compares three parks.\n\nCreated the requested overview: parks by size."
    assert answer_with_missing_file(text, [], default=REASON) == (
        f"It compares three parks.\n\nCreated the requested overview: parks by size.\n\n{REASON}")


@pytest.mark.parametrize("closing", ["", *_MISSING_FILE_REPLIES])
@pytest.mark.parametrize("claim", ["Created the spreadsheet.", "表を作成しました。", "Tabelle in parks.csv erstellt"])
def test_a_sentence_about_the_missing_file_goes_with_it(claim, closing):
    scope = ToolResult("scope", "request_tool_scope", "completed", {"artifact_extensions": [".xlsx"]})
    write = ToolResult("write", "file_write", "completed", {"path": "/a/parks.csv"})
    search = ToolResult("find", "web_search", "completed", {"results": []})
    shell = ToolResult("run", "terminal_exec", "completed", {"stdout": "3"})
    reply = f"{claim}\n\n{closing}".strip()
    assert answer_with_missing_file(reply, [scope, write], default=REASON) == REASON
    # Any other work can be what the sentence tells, and a longer answer holds more than the note.
    failed = ToolResult("open", "browser_read_pages", "failed", {}, "timeout")
    for other in (search, shell, failed):
        assert answer_with_missing_file(reply, [scope, write, other], default=REASON).startswith(claim)
    longer = f"{claim}\n\n- North Park\n- Lake Park"
    assert answer_with_missing_file(longer, [scope, write], default=REASON).startswith(longer)
