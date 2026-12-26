"""Every event of a calendar list stays in front of the model while many mails are read."""
import json

import pytest

from nullion.agent_turn.context import _tool_result_message_payload
from nullion.request_outcomes import excerpt_references
from nullion.retained_work_context import RESEARCH_EVIDENCE_CHARS, bounded_mail_view, mail_history_chars, producer_context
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


def events_of(value):
    if isinstance(value, dict):
        yield from value.get("calendar_events") or ()
        value = list(value.values())
    if isinstance(value, list):
        for item in value:
            yield from events_of(item)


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
    text = json.dumps(outputs, ensure_ascii=False)
    assert all(TITLES[n % 2].format(n) in text for n in range(25))
    assert all(total("ja", n) in text for n in range(30))
    assert len(text) <= limit


@pytest.mark.parametrize("count", [25, 100])
def test_one_program_with_mails_and_events_shows_both(count):
    events, (mails,) = calendar(count, has_more=True), read("m", [mail("fr", n) for n in range(28)])
    result = program("p", [events, mails])
    owners = {row.invocation_id: row for row in (events, mails, result)}
    view = bounded_mail_view(result, result.output, owners, max_chars=24_000, archived=True)
    rows = list(events_of(view))
    assert len(json.dumps(json.dumps(view, ensure_ascii=False), ensure_ascii=False)) - 2 <= 24_000
    assert len(rows) == count and all(TITLES[n % 2].format(n) == row["summary"] for n, row in enumerate(rows))
    assert all(total("fr", n) in str(row["facts"]) for n, row in enumerate(view["opened_messages"]))
    # The read still says that it missed something, and no longer counts as left out.
    assert view["calendar_reads"] == [{"result_count": count, "has_more": True, "window_complete": False}]
    assert "calendar_list" not in json.dumps(view.get("omitted_native_observations", []))
    shown = {ref for row in rows for ref in row.get("evidence_refs", {}).values()}
    assert shown <= set(excerpt_references(events)) and (count > 25 or shown)


def test_the_place_stays_while_there_is_room():
    from nullion.retained_work_context import with_every_calendar_event

    events = calendar(25)
    owners = {events.invocation_id: events}
    roomy, tight = (with_every_calendar_event(events, {}, owners, max_chars=limit)["calendar_events"] for limit in (9000, 4000))
    assert [row["location"] for row in roomy] == [f"Ort {n}" for n in range(25)]
    assert len(tight) == 25 and all(row["start"] and row["summary"] and "location" not in row for row in tight)


def test_mails_are_not_lost_when_only_one_kind_fits():
    from nullion.retained_work_context import _wire_chars

    events, (mails,) = calendar(100), read("m", [mail("fr", n) for n in range(28)])
    both, alone = program("p", [events, mails]), program("q", [mails])
    owners = {row.invocation_id: row for row in (events, mails, both, alone)}

    def totals(result, limit):
        view = bounded_mail_view(result, result.output, owners, max_chars=limit, archived=True)
        assert view is None or _wire_chars(view) <= limit
        return sum(total("fr", n) in json.dumps(view, ensure_ascii=False) for n in range(28))

    # From the first size at which the mails fit alone, the events never push one out.
    limits = range(3000, 24_000, 700)
    first = next(limit for limit in limits if totals(alone, limit) == 28)
    assert all(totals(both, limit) == 28 for limit in limits if limit >= first + 700)
