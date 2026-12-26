from hypothesis import given, strategies as st
import pytest

from nullion.agent_turn.receipts import daily_forecast_fields
from nullion.request_outcomes import _evidence
from nullion.tools import ToolResult


@given(st.integers(1, 14), st.integers(-50, 120), st.booleans())
def test_daily_reference_preserves_one_native_record(index, high, stale):
    day = {"date": f"2026-12-{index:02}", "temperature_max_f": high, "precipitation_probability_max": 0}
    result = ToolResult("a", "weather_forecast", "completed", {"daily": [None] * index + [day, {}, {"date": "x"}]})
    if stale:
        result.response_requirements = {"_retained_observation": {"parent_turn_id": "x"}}
    failed = ToolResult("b", "weather_forecast", "failed", result.output)
    refs = list(daily_forecast_fields([result, failed]))
    if stale:
        assert not refs
        return
    [field] = refs
    assert f"{high}°F" in field["forecast"] and "0%" in field["forecast"]
    proof = {"evidence_ref": field["evidence_ref"]}
    publication = PublicationEvidence()
    publication.forecast_references[field["evidence_ref"]] = result.invocation_id
    [resolved] = _evidence([proof], "verified", [result], publication=publication, research_answer=True)
    assert resolved["json_pointer"] == f"/daily/{index}/date"
    assert not publication.resolve(proof, {"a": result})[0]
    with pytest.raises(ValueError):
        _evidence([proof], "verified", [failed], publication=publication, research_answer=True)


@given(st.sampled_from(["weather", "market_data", "connector", "local_files"]),
       st.sampled_from(["fresh", "mixed", "retained", None]), st.booleans(), st.booleans())
def test_mixed_discovery_keeps_scope_and_recording_private(extra, policy, supplied, reader):
    from nullion.agent_turn.destinations import _companion_discovery_allowed, _public_source_scope_ready

    scope = {"capabilities": ["web", extra], "evidence_policy": policy,
             "selected_tool_names": ["browser_read_pages"] if reader else [],
             "public_source_scope": "supplied_only" if supplied else "open"}
    assert not _public_source_scope_ready(scope)
    results = [ToolResult("p", "browser_read_pages", "completed", {})]
    for private in ("email_search", "calendar_list", "file_read", "browser_run_js", "browser_run_task", "file_download"):
        assert not _companion_discovery_allowed(scope, results + [ToolResult("private", private, "completed", {})])
        for key in ("operations", "native_observations"):
            program = ToolResult("c", "code_mode", "completed", {key: [{"tool_name": private}]})
            assert not _companion_discovery_allowed(scope, results + [program])
    for operations in (3, [{"tool_name": "browser_read_pages", "operation_kind": "write"}]):
        program = ToolResult("c", "code_mode", "completed", {"operations": operations})
        assert not _companion_discovery_allowed(scope, results + [program])
    results.append(ToolResult("c", "code_mode", "completed", {"operations": [{"tool_name": "browser_read_pages"}]}))
    assert _companion_discovery_allowed(scope, results) == (
        reader and not supplied and policy == "fresh" and extra in {"weather", "market_data"})
    assert not _companion_discovery_allowed({**scope, "source_selection_required": True}, results)
