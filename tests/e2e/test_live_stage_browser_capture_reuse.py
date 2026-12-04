"""Live Web and runtime receipts for browser reuse and fresh navigation."""
import os
import re
from time import monotonic, sleep
from statistics import mean

import pytest

from tests.e2e.test_live_stage_web_matrix import _submit, catalogue, live_web

pytestmark = pytest.mark.skipif(
    os.environ.get("NULLION_LIVE_STAGE_E2E") != "1", reason="Explicit real stage acceptance")


def _assert_origin(live_web, followup, origin):
    _, _, _, database, cid, _ = live_web
    for row in followup['tool_results']:
        retained = (row.get('response_requirements') or {}).get('_retained_observation') or {}
        if (row['status'] == 'completed' and retained.get('original_invocation_id') == origin
                and retained.get('parent_turn_id') == followup.get('parent_turn_id')):
            return
    recalled = [r["output"] for r in followup["tool_results"] if r["tool_name"] == "chat_history_search"
                and r["output"].get("result_kind") == "retained_browser_snapshot"]
    deadline = monotonic() + 8
    while True:
        delivered = catalogue._conversation_event_payloads(
            database, cid, event_type="conversation.retained_browser_snapshot")
        records = [row for row in delivered if row["turn_id"] == followup["turn_id"]] + recalled
        if any(record.get("source_invocation_id") == origin for record in records):
            return
        assert monotonic() < deadline, (records, followup["tool_results"])
        sleep(0.25)


def test_recent_train_results_do_not_reopen_browser(live_web, record_property):
    simple = []
    for prompt, expected in [("Reply exactly ORANGE.", "ORANGE"), ("Responde solo AZUL.", "AZUL"),
                             ("Reply exactly GREEN.", "GREEN")]:
        response, turn, elapsed = _submit(live_web, prompt, timeout=30)
        assert expected in response["text"]
        assert not any(r["tool_name"].startswith("browser_") for r in turn["tool_results"])
        simple.append(elapsed)
    record_property("plain_average_ms", mean(simple))
    assert mean(simple) < 10000, simple

    response, turn, baseline = _submit(live_web,
        "On https://www.amtrak.com/home.html, look up live trains and Coach fares for one traveler tomorrow "
        "from Poughkeepsie to New York Penn. Scope browser_run_task as required. After the native preflight, "
        "call browser_run_task with execution_kind=adaptive_interaction and interaction_reason set to "
        "'The station autocomplete and date controls require interaction before fares are displayed.' "
        "Use that browser task to complete the form. Capture the next three "
        "departures displayed, including sold-out status where shown, but show me only the next available "
        "train and its Coach fare for now. If fewer departures are shown, capture what the source displays. Do not book.",
        timeout=300)
    browser = [r for r in turn["tool_results"] if r["tool_name"] == "browser_run_task"
               and r["status"] == "completed" and (
                   r["output"].get("report_status") == "completed"
                   or r["output"].get("report_status") == "partial"
                   and r["output"].get("execution_audit", {}).get("complete") is True)]
    assert browser, response["text"]
    evidence = browser[-1]["output"]
    assert re.search(r"\$\s*\d", response["text"]), response
    for key in ("model_calls", "input_tokens", "model_ms"):
        record_property(f"fresh_browser_{key}", evidence.get("performance", {}).get(key))
    record_property("fresh_ms", baseline)

    options = []
    for row in evidence.get("observations", []):
        quote = " ".join(row.get("quote", "").split())
        fare = re.search(r"\$\s*(\d+)", quote)
        departure = re.search(r"\b\d{1,2}:\d{2}\b", quote)
        if row.get("semantic_role") == "entity" and departure:
            options.append((departure.group(), fare.group(1) if fare else None, "sold out" in quote.casefold()))
    extra = [option for option in options if option[0] not in response["text"]]
    if not extra and any(re.search(r"showing\s+1\s*[-–]\s*1\s+of\s+1\b", row.get("quote", ""), re.I)
                         for row in evidence.get("observations", [])):
        pytest.skip("The source verified that only one departure was listed.")
    assert extra, "The retained capture must include a priced or sold-out alternate departure."
    for prompt in (
            "What about the other trains shown? Include any sold-out departures.",
            "¿Y los otros trenes, incluidos los agotados? Usa los resultados que acabas de ver."):
        reply, followup, elapsed = _submit(live_web, prompt, timeout=75)
        results = followup["tool_results"]
        _assert_origin(live_web, followup, browser[-1]["invocation_id"])
        assert not any(r["tool_name"].startswith(("browser_", "web_")) for r in results), results
        visible = reply["text"].casefold()
        assert any(
            departure in visible and (
                fare and re.search(r"\$\s*" + fare + r"\b", visible)
                or sold_out and re.search(r"sold[ -]out|agotad[oa]s?", visible))
            for departure, fare, sold_out in extra
        ), (extra, reply)
        record_property("reuse_ms", elapsed)
        timing = catalogue.assess_live_latency(elapsed, min(30000, baseline), label="Amtrak retained follow-up")
        record_property("reuse_latency", timing["status"])


def test_native_sequence_on_stage(live_web, record_property):
    response, turn, elapsed = _submit(live_web,
        "Use one code_mode sequence with exactly browser_navigate and browser_extract_text. Navigate to "
        "https://en.wikipedia.org/wiki/Ada_Lovelace, pass the returned session_id to browser_extract_text "
        "with selector and ready_selector both set to h1, and report the captured heading and URL.", timeout=90)
    tools = turn["tool_results"]
    assert "Ada Lovelace" in response["text"] and "wikipedia.org" in response["text"], response
    assert any(t["tool_name"] == "code_mode" and t["status"] == "completed" for t in tools), tools
    assert not any(t["tool_name"] == "browser_run_task" for t in tools), tools
    names = {t["tool_name"] for t in tools if t["status"] == "completed"}
    assert {"browser_navigate", "browser_extract_text"} <= names, tools
    record_property("native_sequence_ms", elapsed)


def test_adaptive_capture_followup_on_stage(live_web, record_property):
    response, turn, baseline = _submit(live_web,
        "Read the language choices around the globe at https://www.wikipedia.org/ using "
        "browser_read_pages with read_kind=items and selector=.central-featured. Capture the English and Japanese labels "
        "and article counts in the same read. For now, show only the English count.",
        timeout=120)
    number_pattern = r"\d[\d, .]{5,}"

    def records(output):
        if output.get("result_kind") == "source_observations" and output.get("report_status") == "completed":
            return [str(row.get("quote", "")) for row in output.get("observations", ())]
        if output.get("result_kind") == "browser_page_collection":
            lines = [line for doc in output.get("documents", ()) for line in doc.get("text", "").splitlines()]
            return ([str(row.get("compact_text", "")) for row in output.get("items", ())]
                    + [" ".join(lines[i:i+2]) for i, line in enumerate(lines) if "日本語" in line]
                    + [str(row.get("compact_text", "")) for row in
                       (output.get("retained_result_page") or {}).get("items", ())])
        return []

    captures = [row for row in turn["tool_results"] if row["tool_name"] in {"browser_run_task", "browser_read_pages"}
                and row["status"] == "completed" and records(row["output"])]
    assert captures and re.search(number_pattern, response["text"]), (response, turn["tool_results"])
    source = captures[-1]
    output = source["output"]
    assert output.get("result_kind") == "browser_page_collection" and (
        output.get("items") or (output.get("retained_result_page") or {}).get("items")), output
    japanese_counts = {re.sub(r"\D", "", number)
                       for text in records(source["output"])
                       if any(label in text.casefold() for label in ("日本語", "japanese"))
                       for number in re.findall(number_pattern, text)}
    assert japanese_counts, source["output"]
    reply, followup, elapsed = _submit(live_web, "¿Y el japonés? Usa la captura anterior.", timeout=45)
    _assert_origin(live_web, followup, source["invocation_id"])
    assert followup.get('response_fulfilled') is True, reply
    assert not any(t["tool_name"].startswith(("browser_", "web_")) and not t["invocation_id"].startswith("continuation:")
                   for t in followup["tool_results"])
    match = re.search(number_pattern, reply["text"])
    assert match and re.sub(r"\D", "", match.group()) in japanese_counts, reply
    record_property("reuse_ms", elapsed)
    assert elapsed < min(30000, baseline), (elapsed, baseline)
