"""Every event of a calendar list stays in front of the model while many mails are read."""
import json

import pytest

from nullion.agent_turn.context import _tool_result_message_payload
from nullion.request_outcomes import excerpt_references
from nullion.retained_work_context import RESEARCH_EVIDENCE_CHARS, calendar_rows, mail_history_chars, producer_context
from nullion.tools import ToolResult
from tests.test_opened_mail_stays_in_view import mail, read, total

TITLES = ("Échéance n°{} — à régler", "支払い期限 {}")


def calendar(count, *, has_more=False):
    return ToolResult("cal", "calendar_list", "completed", {
        "result_count": count, "has_more": has_more, "window_complete": not has_more,
        "results": [{"id": f"event-{n}", "summary": TITLES[n % 2].format(n), "start": f"2028-04-{n % 28 + 1:02d}T09:00:00Z",
                     "end": f"2028-04-{n % 28 + 1:02d}T09:30:00Z", "description": "d" * 400, "location": f"Ort {n}"} for n in range(count)]})


def program(identity, reads):
    from nullion.code_mode import _program_observations

    return ToolResult(identity, "code_mode", "completed", {
        "value": {"n": len(reads)}, "native_observations": _program_observations(reads)["observations"],
        "operations": [{"invocation_id": row.invocation_id, "tool_name": row.tool_name, "operation_kind": "read",
                        "status": "completed"} for row in reads]})


def index_of(view):
    return json.loads(view[-1]["content"][0]["text"].split("\n", 1)[1])


@pytest.mark.parametrize("in_program", [False, True])
def test_events_and_mail_totals_are_both_there_after_many_mails(in_program):
    steps = [[calendar(25)], *(read(f"s{at}", [mail("ja", at * 10 + n) for n in range(10)]) for at in range(3)), [], []]
    messages, results, metadata = [{"role": "user", "content": [{"type": "text", "text": "?"}]}], [], {}
    for at, reads in enumerate(steps):
        if not reads:
            result, reads = ToolResult(f"p{at}", "memory_search", "completed", {"note": "x" * 1500}), []
        elif in_program:
            result = program(f"p{at}", reads)
        else:
            (result,), reads = reads, []
        results += [*reads, result]
        metadata.update({row.invocation_id: {"model_iteration": at} for row in reads})
        metadata[result.invocation_id] = {"tool_use_id": f"u{at}", "model_iteration": at}
        messages += [{"role": "assistant", "content": [{"type": "tool_use", "id": f"u{at}", "name": result.tool_name, "input": {}}]},
                     {"role": "user", "content": [{"type": "tool_result", "tool_use_id": f"u{at}", "content": [
                         {"type": "text", "text": _tool_result_message_payload(result, native_results=reads)}]}]}]
    limit = max(RESEARCH_EVIDENCE_CHARS, mail_history_chars(results, metadata, at, standard=RESEARCH_EVIDENCE_CHARS))
    view, _ = producer_context(messages, results, metadata, history_chars=limit)
    outputs = [json.loads(block["content"][0]["text"])["output"] for message in view for block in message["content"]
               if block.get("type") == "tool_result"]
    text = json.dumps([outputs, index_of(view)], ensure_ascii=False)
    assert all(TITLES[n % 2].format(n) in text for n in range(25))
    assert all(total("ja", n) in text for n in range(30))
    assert len(json.dumps(outputs, ensure_ascii=False)) <= limit


@pytest.mark.parametrize("count", [25, 100])
def test_every_event_is_named_once_for_the_whole_request(count):
    events = calendar(count, has_more=True)
    view = calendar_rows([events], max_chars=12_000)
    rows = view["calendar_events"]
    assert len(json.dumps(view, ensure_ascii=False)) <= 12_000
    assert sorted(row["summary"] for row in rows) == sorted(TITLES[n % 2].format(n) for n in range(count))
    assert "events_not_shown" not in view
    # The read still says that it missed something.
    assert view["calendar_reads"] == [{"result_count": count, "has_more": True, "window_complete": False}]
    shown = {ref for row in rows for ref in row.get("evidence_refs", {}).values()}
    assert shown <= set(excerpt_references(events)) and (count > 25 or shown)


def test_the_place_stays_while_there_is_room():
    events = calendar(25)
    roomy, tight = (calendar_rows([events], max_chars=limit)["calendar_events"] for limit in (9000, 4000))
    assert [row["location"] for row in roomy] == [f"Ort {n}" for n in range(25)]
    assert len(tight) == 25 and all(row["start"] and row["summary"] and "location" not in row for row in tight)


def test_events_without_room_are_counted_and_open_by_their_id():
    from nullion.request_sources import request_sources

    events = calendar(400)
    for n, row in enumerate(events.output["results"]):
        row["start"] = f"2028-{12 - n % 12:02d}-{n % 28 + 1:02d}T09:00:00Z"
    view = calendar_rows([events], max_chars=8_000)
    starts = [row["start"] for row in view["calendar_events"]]
    assert len(json.dumps(view, ensure_ascii=False)) <= 8_000 and len(starts) > 50 and starts == sorted(starts)
    assert view["events_not_shown"] == 400 - len(starts)
    assert view["open_all_events"] == [source.id for source in request_sources([events])]
