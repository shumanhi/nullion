"""Text opened by its ID stays in front of the model until the run does something with it."""
import json

import pytest

from nullion.retained_work_context import INSPECT_TOOL, inspect_retained, opened_text_chars, producer_context
from nullion.request_sources import request_sources
from nullion.tools import ToolResult
from nullion.workflow_reasoning import remember_review_inspections

FACT = "第3工場の生産数は47台"


def page(name, size=24_000):
    return ToolResult(name, "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "documents": [{"url": f"https://{name}.example/", "document_title": name, "text": "段落です。\n" * (size // 6) + FACT + name}],
        "pages": [{"status": "completed", "requested_url": f"https://{name}.example/", "page_url": f"https://{name}.example/",
                   "read_kind": "text"}]})


def conversation(steps, texts):
    messages, metadata = [{"role": "user", "content": [{"type": "text", "text": "?"}]}], {}
    for at, (result, text) in enumerate(zip(steps, texts, strict=True)):
        metadata[result.invocation_id] = {"tool_use_id": f"u{at}", "model_iteration": at}
        messages += [{"role": "assistant", "content": [{"type": "tool_use", "id": f"u{at}", "name": result.tool_name, "input": {}}]},
                     {"role": "user", "content": [{"type": "tool_result", "tool_use_id": f"u{at}",
                                                   "content": [{"type": "text", "text": text}]}]}]
    return messages, metadata


def index_of(view):
    return json.loads(view[-1]["content"][0]["text"].split("\n", 1)[1])


def opened(pages):
    ids = [source.id for source in request_sources(pages) if source.kind == "page"]
    output = inspect_retained({"requests": [{"id": identity} for identity in ids]}, pages, max_chars=48_000)
    cache = {}
    remember_review_inspections(cache, output["windows"], results=pages, references={})
    return ToolResult("look", INSPECT_TOOL, "completed", output), cache


def is_write(result):
    return result.tool_name == "file_write"


def test_opened_pages_are_there_in_later_steps_and_leave_after_the_file():
    pages = [page("one", 18_000), page("two", 18_000)]
    look, cache = opened(pages)
    note = ToolResult("note", "memory_search", "completed", {"note": "x"})
    results = [*pages, look, note]
    messages, metadata = conversation(results, [json.dumps({"output": row.output}, ensure_ascii=False) for row in results])
    room = opened_text_chars(results, cache, is_write)
    view, _ = producer_context(messages, results, metadata, inspection_cache=cache, history_chars=32_000 + room, opened_chars=room)
    shown = "".join(window["content"] for window in index_of(view)["previously_inspected_evidence"])
    assert FACT + "one" in shown and FACT + "two" in shown
    assert opened_text_chars([*results, ToolResult("file", "file_write", "completed", {})], cache, is_write) == 0


def test_an_excerpt_that_was_not_opened_by_id_gets_no_room():
    pages = [page("one")]
    output = inspect_retained({"requests": [{"invocation_id": "one", "json_pointer": "/documents/0/text"}]}, pages)
    cache = {}
    remember_review_inspections(cache, output["windows"], results=pages, references={})
    assert opened_text_chars([*pages, ToolResult("look", INSPECT_TOOL, "completed", output)], cache, is_write) == 0
    assert opened_text_chars(pages, None, is_write) == 0


def test_a_page_that_arrives_shortened_names_its_id_at_once():
    pages = [page("one")]
    messages, metadata = conversation(pages, [json.dumps({"output": {"text": "段落です。"}}, ensure_ascii=False)])
    view, inspectable = producer_context(messages, pages, metadata)
    row, = index_of(view)["source_list"]
    assert inspectable and row["id"] == request_sources(pages)[0].id and row["chars"] > 20_000


def test_a_short_read_adds_nothing():
    pages = [page("one", 600)]
    messages, metadata = conversation(pages, [json.dumps({"output": pages[0].output}, ensure_ascii=False)])
    assert len(producer_context(messages, pages, metadata)[0]) == len(messages)


def test_looking_into_saved_results_is_offered_beside_a_program(monkeypatch):
    from nullion import code_mode
    from nullion.retained_work_context import INSPECT_DEFINITION
    from nullion.tools import ToolRegistry

    monkeypatch.setenv("NULLION_CODE_MODE", "on")
    monkeypatch.setattr(code_mode, "available", lambda: True)
    state = {"retained_inspection_available": True, "tool_results": [page("one")]}
    names = [tool["name"] for tool in code_mode.offer_code_mode([INSPECT_DEFINITION], ToolRegistry(), state=state)]
    assert INSPECT_TOOL in names


def test_each_look_is_recorded_with_counts_and_no_text(monkeypatch):
    from types import SimpleNamespace

    from nullion import latency_tracing
    from nullion.agent_turn.execution import _reuse_proposal, _ToolBatch, _ToolCall
    from nullion.tools import ToolRegistry

    monkeypatch.setattr(latency_tracing, "keeps_detailed_records", lambda: True)
    pages, events = [page("one", 6_000)], []
    ident = next(source.id for source in request_sources(pages) if source.kind == "page")
    state = {"conversation_id": "web:a", "principal_id": "u", "tool_results": pages, "retained_inspection_available": True,
             "tool_registry": ToolRegistry(), "cleanup_scope": "run", "iterations": 4, "user_message": "?", "messages": [], "runtime_store": SimpleNamespace(add_conversation_event=events.append)}
    batch = _ToolBatch(state, [])
    batch.append = batch.activity = lambda *a, **k: None
    batch.render_receipt = lambda result: result
    for at, requests in enumerate(([{"id": ident}, {"search": "第3工場"}], [{"id": ident}], [{"id": "P999"}])):
        _reuse_proposal(batch, _ToolCall(f"c{at}", INSPECT_TOOL, {"requests": requests}))
    first, again, missing = (event["look"] for event in events)
    assert (first["requests"], first["by_id"], first["searches"], first["fields"]) == (2, 1, 1, 0)
    assert first["new_window_chars"] > 5_000 and first["places_opened_before"] == 0
    assert again["places"] == again["places_opened_before"] > 0 and again["new_window_chars"] == 0
    assert missing["places"] == 0 and events[2]["status"] == "failed"
    assert events[0]["iteration"] == 4 and ident not in str(events) and "工場" not in str(events)


def look_through(count, *, write_notes):
    """Open many long pages one after the other, and give the index the model sees after the last one."""
    pages = [page(f"p{n}", 12_000) for n in range(count)]
    ids = [source.id for source in request_sources(pages) if source.kind == "page"]
    results, texts, cache = list(pages), [json.dumps({"output": "x"})] * count, {}
    for n, identity in enumerate(ids):
        notes = {"notes": [{"id": ids[n - 1], "text": f"{FACT}p{n - 1}"}]} if write_notes and n else {}
        output = inspect_retained({"requests": [{"id": identity}], **notes}, results, max_chars=48_000)
        remember_review_inspections(cache, output["windows"], results=pages, references={})
        results.append(ToolResult(f"look{n}", INSPECT_TOOL, "completed", output))
        texts.append(json.dumps({"output": output}, ensure_ascii=False))
    messages, metadata = conversation(results, texts)
    room = opened_text_chars(results, cache, is_write)
    view, _ = producer_context(messages, results, metadata, inspection_cache=cache, history_chars=32_000 + room, opened_chars=room)
    return ids, index_of(view), json.dumps(view, ensure_ascii=False)


def test_when_the_room_is_full_the_newest_texts_stay_whole_and_the_others_are_named():
    ids, index, text = look_through(9, write_notes=False)
    whole = [n for n in range(9) if f"{FACT}p{n}" in text]
    assert len(whole) >= 3 and whole == list(range(9 - len(whole), 9))
    assert index["no_longer_shown"] == ids[:9 - len(whole)]


def test_a_note_keeps_what_a_text_said_after_the_text_left():
    ids, index, text = look_through(9, write_notes=True)
    assert all(f"{FACT}p{n}" in text for n in range(9))
    assert {row["id"] for row in index["own_notes"]["sources"]} == set(ids[:8])


def test_a_note_on_a_source_that_was_never_opened_is_dropped_and_a_wrong_form_refuses_nothing():
    pages = [page("one", 600), page("two", 600)]
    one, two = (source.id for source in request_sources(pages) if source.kind == "page")
    look = ToolResult("look", INSPECT_TOOL, "completed", inspect_retained({"requests": [{"id": one}]}, pages))
    output = inspect_retained({"requests": [{"id": two}], "notes": [
        {"id": one, "text": "x " * 400}, {"id": two, "text": "y"}, {"id": "P999", "text": "z"}, "?"]}, [*pages, look])
    note, = output["notes"]
    assert note["id"] == one and len(note["text"]) <= 300
    assert "notes" not in inspect_retained({"requests": [{"id": two}], "notes": "?"}, pages)


def test_a_note_with_a_number_that_the_source_does_not_have_is_marked():
    pages = [page("one", 18_000), page("two", 18_000)]
    one, two = (source.id for source in request_sources(pages) if source.kind == "page")
    look = ToolResult("look", INSPECT_TOOL, "completed", inspect_retained({"requests": [{"id": one}, {"id": two}]}, pages))
    output = inspect_retained({"requests": [{"id": two}], "notes": [
        {"id": one, "text": "第3工場 47台"}, {"id": two, "text": "第3工場 740台, 2027-01-15"}]}, [*pages, look])
    assert [note.get("unconfirmed", False) for note in output["notes"]] == [False, True]
    results = [*pages, look, ToolResult("again", INSPECT_TOOL, "completed", output)]
    messages, metadata = conversation(results, [json.dumps({"output": row.output}, ensure_ascii=False) for row in results])
    view, _ = producer_context(messages, results, metadata)
    assert [row.get("unconfirmed", False) for row in index_of(view)["own_notes"]["sources"]] == [False, True]


@pytest.mark.parametrize("cited", ["look", "program"])
def test_a_note_is_never_proof_also_when_a_program_prints_it(cited):
    from nullion.request_outcomes import apply_scope
    from nullion.tools import ToolRegistry

    source = page("one", 600)
    one, = (row.id for row in request_sources([source]) if row.kind == "page")
    look = ToolResult("first", INSPECT_TOOL, "completed", inspect_retained({"requests": [{"id": one}]}, [source]))
    noted = ToolResult("look", INSPECT_TOOL, "completed", inspect_retained(
        {"requests": [{"id": one}], "notes": [{"id": one, "text": FACT}]}, [source, look]))
    printed = ToolResult("program", "code_mode", "completed", {"value": FACT, "operations": []})
    pointer = {"look": "/notes/0/text", "program": "/value"}[cited]
    goals = apply_scope({}, {"required_outcomes": [{"id": "g", "kind": "fact", "description": "生産数"}]}, [])

    def close(ref):
        return apply_scope(goals, {"outcome_updates": [{"id": "g", "status": "verified", "evidence": [ref]}]},
                           [source, look, noted, printed], registry=ToolRegistry())

    with pytest.raises(ValueError):
        close({"invocation_id": cited, "json_pointer": pointer, "value": FACT})
    text = source.output["documents"][0]["text"]
    assert close({"invocation_id": "one", "json_pointer": "/documents/0/text", "value": text})["g"]["status"] == "verified"
