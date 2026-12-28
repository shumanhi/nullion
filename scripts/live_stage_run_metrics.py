"""Summarize an existing live Web run without new provider requests.

Usage: python scripts/live_stage_run_metrics.py EVIDENCE_DIR [--database STAGE_DB]
"""
import argparse
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3


def read_json_lines(path):
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def summarize(events):
    models = [event for event in events if event.get("event_type") == "conversation.model_timing"]
    tools = [event for event in events if event.get("event_type") == "conversation.tool_timing"]
    outputs = {}
    for event in events:
        if event.get("event_type") != "conversation.chat_turn":
            continue
        for result in event.get("tool_results") or ():
            output = result.get("output")
            if result.get("invocation_id") and isinstance(output, dict) and not output.get("truncated"):
                data = json.dumps(output, sort_keys=True, separators=(",", ":")).encode()
                outputs[result.get("invocation_id")] = hashlib.sha256(data).digest()
    repeats = defaultdict(list)
    for event in tools:
        if event.get("argument_fingerprint"):
            key = (event.get("conversation_id"), event.get("cron_run_id"), event.get("turn_id"),
                   event.get("tool_name"), event["argument_fingerprint"])
            repeats[key].append(event)
    repeated = []
    for (_, _, turn_id, tool, _), group in repeats.items():
        if len(group) < 2:
            continue
        observed = [outputs.get(row.get("invocation_id")) for row in group]
        repeated.append({
            "tool": tool, "calls": len(group), "statuses": [row.get("status") for row in group],
            "milliseconds": round(sum(row.get("duration_ms") or 0 for row in group), 1),
            "turn_id_recorded": turn_id is not None,
            "recorded_output": ("unavailable" if None in observed else
                                "unchanged" if len(set(observed)) == 1 else "changed"),
        })
    # Browser model calls are nested in the tool duration. They have no
    # conversation.model_timing event and must not be added to wall time.
    browser = [row["performance"] for row in tools if row.get("tool_name") in {"browser_run_task", "browser_read_pages"}
               and isinstance(row.get("performance"), dict)]
    browser_calls = sum(row.get("model_calls", 0) for row in browser)
    usage = {}
    usage_counts = {}
    for key in ("input_tokens", "cached_input_tokens", "cache_write_tokens", "output_tokens", "total_tokens", "reasoning_tokens"):
        values = [v for row in models if type(v := (row.get("usage") or {}).get(key)) is int and v >= 0]
        nested = [row for row in browser if type(row.get(key)) is int and row[key] >= 0]
        if values or nested:
            usage[key] = sum(values) + sum(row[key] for row in nested)
            usage_counts[key] = len(values) + sum(
                row.get(key + "_reported_calls", row.get("usage_reported_calls", 0)) for row in nested)
    return {
        "model_calls": len(models) + browser_calls,
        "browser_model_calls": browser_calls,
        "model_ms": round(sum(row.get("duration_ms") or 0 for row in models)
                          + sum(row.get("model_ms", 0) for row in browser), 1),
        "peak_model_input_chars": max((row.get("text_chars") or 0 for row in models), default=0),
        "token_usage_reported": usage,
        "calls_reporting_each_token_count": usage_counts,
        "model_rounds": [
            {"iteration": row.get("iteration"), "attempt": row.get("model_attempt"), "phase": row.get("research_phase"),
             "milliseconds": row.get("duration_ms"), "input_chars": row.get("text_chars"),
             "usage": row.get("usage") or {}, "stop_reason": row.get("stop_reason"),
             "completion_reason": row.get("completion_reason")}
            for row in models
        ],
        "turn_wall_ms": [row["total_ms"] for row in events
                         if row.get("event_type") == "conversation.latency_timing"
                         and isinstance(row.get("total_ms"), (int, float))],
        "tool_calls": len(tools),
        "tool_ms": round(sum(row.get("duration_ms") or 0 for row in tools), 1),
        "scope_calls": sum(row.get("tool_name") == "request_tool_scope" for row in tools),
        "browser_listing_extractions": [extraction for row in tools
                                         for extraction in row.get("browser_listing_extractions", ())],
        "rejected_outcome_updates": sum(row.get("outcome_rejection_count") or 0 for row in tools),
        "repeated_tool_candidates": repeated,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("evidence", type=Path)
    parser.add_argument("--database", type=Path, default=Path.home() / ".nullion-stage/runtime.db")
    args = parser.parse_args()
    cases = [row for row in read_json_lines(args.evidence / "case-results.jsonl") if row["phase"] == "call"]
    case_ids = defaultdict(set)
    for path in (args.evidence / "ui-boundary").glob("*/frames.json"):
        packet = json.loads(path.read_text())
        ids = case_ids[packet["test_nodeid"]]
        ids.add(packet["conversation_id"])
        ids.update(frame["conversation_id"] for frame in packet["frames"] if frame.get("conversation_id"))
    events_by_conversation = defaultdict(list)
    if cases:
        earliest = min(row["recorded_at"] - row["duration_seconds"] for row in cases)
        since = datetime.fromtimestamp(earliest, timezone.utc).isoformat()
        ids = sorted({cid for group in case_ids.values() for cid in group})
        if ids:
            uri = args.database.resolve().as_uri() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True, timeout=5)) as conn:
                placeholders = ",".join("?" for _ in ids)
                rows = conn.execute(f"""SELECT payload FROM conversation_events
                    WHERE collection='conversation_events' AND updated_at>=?
                    AND json_extract(payload,'$.conversation_id') IN ({placeholders})
                    AND json_extract(payload,'$.event_type') IN
                    ('conversation.model_timing','conversation.tool_timing','conversation.chat_turn','conversation.latency_timing')
                    ORDER BY updated_at""", (since, *ids))
                from nullion.chat_row_encryption import decrypt_chat_row
                for (payload,) in rows:
                    event = json.loads(decrypt_chat_row(args.database, payload))
                    events_by_conversation[event["conversation_id"]].append(event)
    report = []
    for case in cases:
        ids = case_ids[case["nodeid"]]
        events = [event for cid in sorted(ids) for event in events_by_conversation[cid]]
        report.append({
            "case": case["nodeid"], "outcome": case["outcome"],
            "case_seconds": round(case["duration_seconds"], 2),
            "runtime_evidence_found": bool(events), **summarize(events),
        })
    target = args.evidence / "runtime-metrics.json"
    target.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(f"Wrote metrics for {len(report)} live cases to {target}")


if __name__ == "__main__":
    main()
