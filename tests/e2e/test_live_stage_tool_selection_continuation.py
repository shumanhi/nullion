"""Replay the local-model failures through Stage's real chat and tool boundary."""
from dataclasses import replace
import json
import os
from pathlib import Path
from uuid import uuid4

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("NULLION_LIVE_STAGE_E2E") != "1",
    reason="requires authorized live Stage model and read-only tools",
)


def _replay(prompt, record_property):
    from scripts import live_stage_chat_contract_probe as probe

    base = os.environ.get("NULLION_LIVE_BASE_URL", "http://127.0.0.1:8753").rstrip("/")
    db = Path(os.environ.get("NULLION_LIVE_RUNTIME_DB", str(Path.home() / ".nullion-stage/runtime.db")))
    assert db.exists(), "Live tool selection requires backing runtime evidence"
    conversation = "web:tool-continuation-" + uuid4().hex
    try:
        response, elapsed = probe._post_json(base + "/api/chat",
            {"text": prompt, "conversation_id": conversation}, timeout=300)
    except BaseException:
        probe._post_json(base + "/api/chat", {"text": "/stop", "conversation_id": conversation}, timeout=30)
        raise
    event = probe._chat_turn_for_user_message_with_poll(db, conversation, prompt)
    record_property("conversation_id", conversation)
    record_property("elapsed_ms", elapsed)
    assert event, response
    return probe, base, db, response, event, elapsed


def test_live_screenshot_executes_browser_instead_of_delivering_history(record_property):
    prompt = "Go to cnn.com and send me a screenshot"
    probe, base, db, response, event, elapsed = _replay(prompt, record_property)
    names = probe._tool_names_from_chat_turn(event)
    # An old PNG surfaced by history search must not satisfy a new capture.
    assert "browser_screenshot" in names, (response, names)
    assert names.intersection({"browser_navigate", "browser_run_task", "browser_read_pages"}), names
    scenario = replace(probe.SCENARIOS["browser_page_screenshot_artifact_delivery"],
        prompt=prompt, expected_capture_url=None)
    probe._assert_contract(scenario, response=response, elapsed_ms=elapsed,
        tool_names=names, runtime_db_available=True,
        tool_output_texts=[json.dumps(row) for row in event.get("tool_results", [])])
    from urllib.parse import urlsplit
    capture = next(row["output"] for row in event["tool_results"]
                   if row["tool_name"] == "browser_screenshot" and row["status"] == "completed")
    assert urlsplit(capture["page_url"]).hostname in {"cnn.com", "www.cnn.com"}
    assert any(row["name"] == Path(capture["artifact_path"]).name for row in response["artifacts"])
    assert event.get("response_fulfilled") is not False
    artifacts = probe._download_and_check_artifacts(base, response.get("artifacts") or [],
        scenario=scenario, timeout=30)
    assert artifacts, response


def test_live_calendar_selects_current_account_read(record_property):
    _, _, _, response, event, _ = _replay("Whats in my calender for this weekend?", record_property)
    reads = [row for row in event.get("tool_results", []) if row.get("tool_name") == "calendar_list"]
    assert reads, (response, [row.get("tool_name") for row in event.get("tool_results", [])])
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo

    now = datetime.now(ZoneInfo("America/New_York"))
    saturday = (now + timedelta(days=5 - now.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    result = reads[-1]
    assert result["status"] == "completed", result.get("error")
    output = result["output"]
    assert datetime.fromisoformat(output["start"]) == saturday
    assert datetime.fromisoformat(output["end"]) == saturday + timedelta(days=2)
    assert response["text"].strip() and event.get("response_fulfilled") is not False
    if output["results"]:
        for row in output["results"]:
            title = row.get("summary") or row.get("title")
            if title:
                assert title in response["text"]
            start = row.get("start", {})
            if start.get("dateTime"):
                local = datetime.fromisoformat(start["dateTime"]).astimezone(now.tzinfo)
                assert local.strftime("%A") in response["text"]
                assert local.strftime("%B %-d") in response["text"] or local.date().isoformat() in response["text"]
    else:
        assert output["window_complete"] and output["result_count"] == 0


def test_live_plain_chat_latency_stays_on_fast_path():
    from scripts import live_stage_chat_contract_probe as probe

    base = os.environ.get("NULLION_LIVE_BASE_URL", "http://127.0.0.1:8753").rstrip("/")
    db = os.environ.get("NULLION_LIVE_RUNTIME_DB", str(Path.home() / ".nullion-stage/runtime.db"))
    assert probe.shared_live_baseline(["--base-url", base, "--runtime-db", db,
        "--scenario", "simple", "--repeat", "2"]) == 0


@pytest.mark.parametrize("prompt", [
    pytest.param("Use pdf_create now to create and attach a .pdf titled Moon with the text "
                 "'The Moon orbits Earth.' Return the actual file.", id="named-producer"),
    pytest.param("Generate a pdf with random fact", id="open-ended"),
    pytest.param("Create and attach a .pdf with one random fact about the Moon. Pick the fact yourself.",
                 id="explicit-format"),
])
def test_live_pdf_is_created_in_current_turn(record_property, prompt):
    probe, base, _, response, event, _ = _replay(prompt, record_property)
    assert any(row["tool_name"] in {"pdf_create", "document_create"} and row["status"] == "completed"
               for row in event["tool_results"]), probe._tool_names_from_chat_turn(event)
    pdf, = [item for item in response["artifacts"] if item["name"].lower().endswith(".pdf")]
    data, _ = probe._artifact_bytes(base, pdf, timeout=30)
    assert data.startswith(b"%PDF-")


def test_live_computer_inspection_reaches_tool_or_approval(record_property):
    probe, _, _, response, event, _ = _replay("Find the biggest file on my laptop", record_property)
    reads = [row for row in event["tool_results"]
             if row["tool_name"] in {"terminal_exec", "file_search", "file_list"}]
    assert response.get("text")
    assert (response.get("suspended_for_approval") and response.get("approval_id")) or any(
        row["status"] in {"completed", "approval_required"} for row in reads
    ), probe._tool_names_from_chat_turn(event)
