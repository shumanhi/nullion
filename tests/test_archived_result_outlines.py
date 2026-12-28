"""An older result that no longer fits still tells the model what it found."""
import json

import pytest

from nullion.retained_work_context import ARCHIVED_OUTLINE_FLOOR_CHARS, inspect_retained, producer_context
from nullion.tools import ToolResult
from nullion.workflow_reasoning import evidence_outline, remember_review_inspections


def events(call):
    return "calendar_list", {"results": [
        {"id": f"e{call}-{n}", "title": f"会議 {call}-{n}", "start": {"dateTime": f"2026-12-2{n % 9}T09:00:00"},
         "notes": "n" * 200} for n in range(30)]}


def controls(call):
    return "browser_snapshot", {"snapshot": {
        "url": f"https://site.test/{call}", "title": f"Réserver {call}",
        "elements": [{"element_id": f"n-{call}-{n}", "name": f"Mesa {n}", "html": "h" * 200} for n in range(30)]}}


def files(call):
    return "file_search", {"matches": [{"path": f"/work/{call}/{n}.txt", "excerpt": "x" * 200} for n in range(26)]}


def view(make, count, history_chars, **options):
    messages, results, metadata = [{"role": "user", "content": [{"type": "text", "text": "q"}]}], [], {}
    for call in range(count):
        tool, output = make(call)
        result = ToolResult(f"inv{call}", tool, "completed", output)
        results.append(result)
        metadata[result.invocation_id] = {"tool_use_id": f"use{call}"}
        payload = json.dumps({"invocation_id": result.invocation_id, "status": "completed", "output": output})
        messages += [
            {"role": "assistant", "content": [{"type": "tool_use", "id": f"use{call}", "name": tool, "input": {}}]},
            {"role": "user", "content": [{"type": "tool_result", "tool_use_id": f"use{call}",
                                          "content": [{"type": "text", "text": payload}]}]}]
    shown, _ = producer_context(messages, results, metadata, history_chars=history_chars,
                                protected_result=lambda _: False, **options)
    outputs = [json.loads(block["content"][0]["text"])["output"] for message in shown
               for block in message["content"] if block.get("type") == "tool_result"]
    return outputs, results


def at(value, pointer):
    for part in pointer.split("/")[1:]:
        value = value[int(part)] if isinstance(value, list) else value[part.replace("~1", "/").replace("~0", "~")]
    return value


@pytest.mark.parametrize("make", [events, controls, files])
@pytest.mark.parametrize("count", [3, 6, 9])
def test_older_results_keep_an_exact_outline_when_the_newest_fills_the_budget(make, count):
    (*older, newest), results = view(make, count, history_chars=6_000)
    assert newest == results[-1].output
    for output, result in zip(older, results):
        outline = output["values_by_json_pointer"]
        assert outline and all(at(result.output, pointer) == value for pointer, value in outline.items())
        assert len(json.dumps(outline, ensure_ascii=False)) <= ARCHIVED_OUTLINE_FLOOR_CHARS
    assert sum(len(json.dumps(output, ensure_ascii=False)) for output in older) <= 6_000 // 4 + 60 * len(older)


def test_results_that_fit_are_shown_whole():
    outputs, results = view(files, 2, history_chars=200_000)
    assert outputs == [result.output for result in results]


def test_outline_names_records_before_bookkeeping_and_never_shortens_a_value():
    value = {"driver": "x", "a/b": {"elapsed": 3, "status": "completed"},
             "rows": [{"id": "1", "title": "嵐"}, {"id": "2", "title": "嵐"}, {"id": "3", "title": "t" * 400}]}
    outline = evidence_outline(value, max_chars=600)
    assert list(outline)[:2] == ["/rows/0/title", "/rows/1/title"] and "/rows/2/title" not in outline
    assert outline["/a~1b/status"] == "completed" and outline["/a~1b/elapsed"] == 3
    assert evidence_outline(value, max_chars=10) is None and evidence_outline({}, max_chars=600) is None


@pytest.mark.parametrize("tool,output", [
    ("terminal_exec", {"exit_code": 1, "stdout": "ok " * 1500 + "FAILED 3 tests"}),
    ("seat_check", {"ok": False, "seats": 0, "text": "満席です。" * 900})])
def test_a_view_that_only_shortened_its_text_is_not_replaced(tool, output):
    (*older, _), _ = view(lambda call: (tool if call < 3 else "file_search",
                                        output if call < 3 else files(call)[1]), 4, history_chars=9_000)
    for shown in older:
        assert "values_by_json_pointer" not in shown
        assert shown.get("exit_code") == output.get("exit_code")
        assert all(len(shown[key]) >= 100 for key in output if isinstance(output[key], str))


@pytest.mark.parametrize("count,make", [(40, lambda _: ("file_search", {"ok": True})), (20, files)])
def test_outlines_do_not_push_out_text_the_model_already_inspected(count, make):
    text = "".join(f"{n:05d} 記録 " for n in range(1500))
    messages, results, metadata = [{"role": "user", "content": [{"type": "text", "text": "q"}]}], [], {}
    for call in range(count):
        tool, output = ("browser_extract_text", {"text": text}) if not call else make(call)
        results.append(ToolResult(f"inv{call}", tool, "completed", output))
        metadata[f"inv{call}"] = {"tool_use_id": f"use{call}"}
        payload = json.dumps({"invocation_id": f"inv{call}", "status": "completed", "output": output})
        messages += [
            {"role": "assistant", "content": [{"type": "tool_use", "id": f"use{call}", "name": tool, "input": {}}]},
            {"role": "user", "content": [{"type": "tool_result", "tool_use_id": f"use{call}",
                                          "content": [{"type": "text", "text": payload}]}]}]
    cache = {}
    windows = inspect_retained({"requests": [{"invocation_id": "inv0", "json_pointer": "/text", "offset": at,
                                              "length": 2000} for at in (0, 2000, 4000)]}, results)["windows"]
    remember_review_inspections(cache, windows, results=results, references={})
    shown, _ = producer_context(messages, results, metadata, history_chars=32_000, protected_result=lambda _: False,
                                inspection_cache=cache)
    last = shown[-1]["content"][0]["text"]
    kept = json.loads(last[last.index("{"):])["previously_inspected_evidence"]
    assert sum(len(window["content"]) for window in kept) >= 5_900


def test_rows_named_only_by_a_date_keep_their_numbers():
    days = [{"date": f"2026-12-{n:02d}", "high": n, "low": -n, "summary": "曇り"} for n in range(1, 29)]
    outline = evidence_outline({"daily": days}, max_chars=600)
    shown = sum(f"/daily/{n}/date" in outline for n in range(28))
    assert shown >= 5 and all(outline[f"/daily/{n}/high"] == n + 1 for n in range(shown - 1))


def test_rows_named_only_by_a_date_keep_their_short_text():
    rows = [{"date": f"2026-12-{n:02d}", "merchant": f"店{n}", "amount": n} for n in range(1, 29)]
    outline = evidence_outline({"rows": rows}, max_chars=600)
    shown = sum(f"/rows/{n}/date" in outline for n in range(28))
    assert shown >= 4 and all(outline[f"/rows/{n}/merchant"] == f"店{n + 1}" for n in range(shown - 1))


@pytest.mark.parametrize("text", ["WINDOW 1; Carrier Q; USD 210", "窓口 2、航空会社Q、180ドル"])
def test_a_short_page_read_keeps_its_own_text(text):
    page = {"length": len(text), "selector": "body", "session_id": "s" * 24, "result_kind": "browser_rendered_text",
            "page_url": "https://a.test/?" + "q" * 100, "observation_setup": {"url": "https://a.test/" + "z" * 100, "id": "i" * 30},
            "record": {"text": text, "url": "https://a.test/?" + "q" * 100}, "text": text}
    outline = evidence_outline(page, max_chars=300)
    assert outline["/text"] == text and outline["/page_url"] == page["page_url"]


@pytest.mark.parametrize("text", [
    "Search\nWINDOW 2026-10-14/2026-10-18; AAA-BBB; direct; Carrier Q; 09:00–12:00; USD 210",
    "検索\n期間 2026-10-14/2026-10-18、AAA-BBB、直行便、航空会社Q、09:00–12:00、210ドル、荷物1個まで無料"])
def test_a_short_read_is_never_cut_in_the_middle(text):
    """'Search\\nW USD 210' reads like a fact of its own, and a cut address leads nowhere."""
    page = {"session_id": "default-" + "7" * 30, "length": len(text), "links": [],
            "link_coverage": {"scope_found": True, "observed_count": 0, "returned_count": 0, "truncated": False},
            "page_url": "http://a.test/?route=AAA-BBB&window=2026-10-14&mode=direct", "document_title": "", "headings": [],
            "heading_coverage": {"scope_found": True, "observed_count": 0, "returned_count": 0, "truncated": False}, "text": text}
    views = 0
    for room in range(2_000, 12_000, 250):
        (*older, _), _ = view(lambda call: ("browser_extract_text", page) if call < 6 else files(call), 7, history_chars=room)
        for shown in older:
            values = (shown or {}).get("values_by_json_pointer") or {f"/{key}": item for key, item in (shown or {}).items()}
            assert values.get("/text", text) == text and values.get("/page_url", page["page_url"]) == page["page_url"], room
            views += "/text" in values
    assert views


@pytest.mark.parametrize("room", [900, 1_200, 2_000])
def test_a_shortened_text_shows_where_something_is_missing(room):
    from nullion.workflow_reasoning import compact_evidence_value

    text = "検索 WINDOW 2026-10-14/2026-10-18; Carrier Q; 09:00–12:00; USD 210"
    page = {"text": text, "links": [{"text": f"{n} " + "título largo " * 20} for n in range(14)]}
    shown, omitted = compact_evidence_value(page, max_chars=room)
    assert omitted and len(json.dumps(shown, ensure_ascii=False)) <= room
    for value, whole in [(shown["text"], text), *zip([row["text"] for row in shown["links"]], [row["text"] for row in page["links"]])]:
        start, mark, end = value.partition(" … ")
        assert not value or value == whole or (mark and whole.startswith(start) and whole.endswith(end))
