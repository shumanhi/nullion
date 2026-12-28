"""The first call of a request must know that a chart is a picture; it has its own short schema."""
from nullion.turn_context_policy import _CHART_FORMAT_GUIDANCE, compact_initial_scope


def test_the_short_schema_keeps_what_the_full_one_says_about_charts():
    from nullion.turn_context_policy import _SCOPE_REQUEST_TOOL_SPEC as spec

    full = spec.input_schema

    names = {"type": "array", "items": {"type": "string", "enum": ["file_read", "image_render"]}}
    short = compact_initial_scope({"name": "request_tool_scope", "description": "",
                                   "input_schema": {**full, "properties": {**full["properties"], "tool_names": names}}})
    schema = short.get("input_schema") or short["function"]["parameters"]
    for properties in (full["properties"], schema["properties"]):
        assert _CHART_FORMAT_GUIDANCE in properties["artifact_extensions"]["description"]
    assert "[]" in schema["properties"]["artifact_extensions"]["description"]
    # A workbook with a chart in it stays one file, also for a scheduled job.
    assert "inside a requested file" in _CHART_FORMAT_GUIDANCE and "adds no format" in _CHART_FORMAT_GUIDANCE
