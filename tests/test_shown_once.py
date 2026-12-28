"""What a step read is shown whole once, in the next step."""
import json

from nullion.request_sources import request_sources
from nullion.retained_work_context import model_evidence_chars, producer_context
from nullion.shown_once import is_note
from nullion.tools import ToolResult
from tests.test_opened_sources_stay_in_view import FACT, conversation, index_of, is_write, page


def steps(results):
    """The views of every step of a run, as the model gets them."""
    messages, metadata = conversation(results, [json.dumps({"output": row.output}, ensure_ascii=False) for row in results])
    views = []
    for at in range(1, len(results) + 1):
        children = {row["invocation_id"] for result in results[:at] for row in (result.output or {}).get("operations", ())}
        done = [*(PAGES[name] for name in PAGES if name in children), *results[:at]]
        view, _ = producer_context(messages[:1 + 2 * at], done, metadata, history_chars=32_000, is_action=is_write, show_reads=True)
        views.append(view)
    return views


PAGES = {}


def program(*pages):
    """A program that read these pages and printed only a word."""
    PAGES.update({row.invocation_id: row for row in pages})
    name = "program-" + "-".join(row.invocation_id for row in pages)
    return ToolResult(name, "code_mode", "completed", {"value": "ok", "operations": [
        {"invocation_id": row.invocation_id, "tool_name": row.tool_name, "status": "completed"} for row in pages]})


def written(view):
    return json.dumps(view, ensure_ascii=False)


def note(name="note"):
    return ToolResult(name, "memory_search", "completed", {"note": name})


def test_what_a_program_read_is_in_the_next_step_whole_and_once():
    pages = [page("one", 18_000), page("two", 12_000)]
    first, second = steps([program(*pages), note()])
    assert FACT + "one" in written(first) and FACT + "two" in written(first)
    assert FACT + "one" not in written(second)
    assert {row["id"] for row in index_of(second)["source_list"]} >= {source.id for source in request_sources(pages)}


def test_the_older_part_of_a_request_does_not_grow():
    views = steps([program(page(f"page{at}", 9_000)) for at in range(12)])
    assert FACT + "page11" in written(views[-1]) and max(len(written(view)) for view in views) < 40_000


def test_a_text_that_is_longer_than_one_look_says_where_it_goes_on():
    view, = steps([program(page("long", 90_000))])
    read = next(message for message in view if "read_text" in written([message]))
    windows = json.loads(read["content"][0]["text"].split("\n", 1)[1])["read_text"]
    assert 30_000 < sum(window["shown_chars"] for window in windows) <= 48_000
    assert all(window["total_chars"] > 90_000 for window in windows)


def test_a_text_that_already_stands_there_is_not_repeated():
    view, = steps([page("one", 6_000)])
    assert written(view).count(FACT + "one") == 1


def test_a_page_beside_a_mail_is_shown_too():
    mail = ToolResult("mail", "email_read", "completed", {"message": {"id": "m", "subject": "s", "body": "b"}})
    view, = steps([program(page("one", 9_000), mail)])
    assert FACT + "one" in written(view)


def test_the_step_after_a_file_was_written_shows_no_text_again():
    PAGES.update({"one": page("one", 9_000)})
    both = ToolResult("both", "file_write", "completed", {"operations": [{"invocation_id": "one", "tool_name": "browser_read_pages"}]})
    view, = steps([both])
    assert FACT + "one" not in written(view)


def test_a_step_that_gets_its_pages_another_way_shows_nothing_twice():
    result = program(page("one", 9_000))
    messages, metadata = conversation([result], ["{}"])
    view, _ = producer_context(messages, [PAGES["one"], result], metadata)
    assert FACT + "one" not in written(view)


def test_notes_count_wherever_they_stand_and_a_reminder_only_once():
    results = [program(page("one", 9_000)), program(page("two", 9_000))]
    messages, metadata = conversation(results, ["{}", "{}"])
    metadata = {name: {**row, "model_iteration": 0} for name, row in metadata.items()}
    messages = [*messages[:1], {"role": "assistant", "content": [*messages[1]["content"], *messages[3]["content"]]}, messages[2],
                messages[4], {"role": "user", "content": [{"type": "text", "text": "reminder"}]}]
    start = len(messages)
    view, _ = producer_context(messages, [PAGES["one"], PAGES["two"], *results], metadata, is_action=is_write, show_reads=True)
    notes = [message for message in view if is_note(message)]
    assert len(notes) == 2
    counted = model_evidence_chars(view, context_start=start + len(notes))
    expected = model_evidence_chars([row for row in view if not is_note(row)], context_start=start) + sum(len(row["content"][0]["text"]) for row in notes)
    assert counted == expected and len(written(notes)) > 18_000
