from datetime import datetime, timedelta
from urllib.parse import parse_qs, urlsplit

from hypothesis import example, given, settings, strategies as st
from jsonpointer import resolve_pointer

from nullion.agent_turn.context import _weather_forecast_preview
from nullion.tools import ToolInvocation, _build_weather_forecast_handler


@settings(max_examples=45, deadline=None)
@given(hour=st.integers(0, 23), count=st.integers(1, 168), available=st.integers(0, 168))
@example(hour=20, count=4, available=4)
@example(hour=23, count=3, available=0)
def test_hourly_window_keeps_exact_native_pointers(hour, count, available):
    current = datetime(2026, 12, 19, hour)
    queries = []

    def network(url, timeout):
        queries.append(parse_qs(urlsplit(url).query))
        times = [(current + timedelta(hours=i)).isoformat(timespec="minutes") for i in range(available)]
        return {"current": {"time": (current + timedelta(minutes=15)).isoformat(timespec="minutes")},
                "hourly": {"time": times, "precipitation_probability": [i % 101 for i in range(available)]}}

    result = _build_weather_forecast_handler(network)(ToolInvocation(
        invocation_id="horas", principal_id="web:operator", tool_name="weather_forecast",
        arguments={"latitude": 41, "longitude": -74, "include_hourly": True, "hourly_hours": count},
    ))
    assert result.status == "completed"
    assert len(queries) == 1 and queries[0]["forecast_hours"] == [str(count)]
    assert len(result.output["hourly"]) == min(available, count)
    preview = _weather_forecast_preview(result.output)
    assert len(preview["hourly"]) == min(24, available, count)
    for index, row in enumerate(preview["hourly"]):
        for key, value in row.items():
            assert resolve_pointer(result.output, f"/hourly/{index}/{key}") == value


@settings(max_examples=20, deadline=None)
@given(count=st.integers(1, 16), wide=st.booleans(), partial=st.booleans(), volume=st.integers(0, 10**12))
@example(count=16, wide=True, partial=True, volume=0)
def test_quote_collections_keep_native_values_and_row_order(count, wide, partial, volume):
    from nullion.agent_turn.context import _compact_tool_output_for_model_context
    from nullion.tools import _build_market_quote_handler

    symbols = [f"A{i}" for i in range(count)]
    def fetch(symbol, timeout):
        if partial and symbol == symbols[-1]:
            raise ValueError("unavailable")
        return {"symbol": symbol, "volume": volume + symbols.index(symbol), "name": "名称" * (600 if wide else 1)}

    result = _build_market_quote_handler(fetch)(ToolInvocation(invocation_id="株", principal_id="web:operator", tool_name="market_quote",
                      arguments={"symbols": symbols}))
    view = _compact_tool_output_for_model_context("market_quote", result.output)
    if "collection_views" in view:
        table, = view["collection_views"]
        assert table["json_pointer"] == "/quotes"
        rows = [dict(zip(table["columns"], row, strict=True)) for row in table["rows"]]
    else:
        rows = view["quotes"]
    if partial:
        assert [r["symbol"] for r in view["errors"]] == [symbols.pop()]
    assert [(r["symbol"], r["volume"]) for r in rows] == [(s, volume+i) for i, s in enumerate(symbols)]


@settings(max_examples=40, deadline=None)
@given(minutes=st.integers(1, 10080), shift=st.integers(-120, 120),
       stamp=st.sampled_from(["2026-03-08T07:00Z", "2026-11-01T06:00Z", "2026-12-20T01:00Z"]),
       zone=st.sampled_from(["America/New_York", "Asia/Kathmandu", "auto"]))
@example(minutes=180, shift=45, stamp="2026-12-20T01:00Z", zone="America/New_York")
@example(minutes=180, shift=0, stamp="2026-12-20T01:00Z", zone="America/New_York")
def test_elapsed_window_includes_final_interval_once(minutes, shift, stamp, zone):
    from datetime import UTC
    from zoneinfo import ZoneInfo
    from nullion.chat_operator import _filter_direct_safe_read_arguments
    from nullion.time_coverage import TimeWindow

    start = datetime.fromisoformat(stamp) + timedelta(minutes=shift)
    context = {"request_time_context": {"accepted_at_utc": start.isoformat()}}
    args = {"latitude": 41, "longitude": -74, "duration_minutes": minutes, "timezone": zone}
    queries = []

    def network(url, timeout):
        queries.append(parse_qs(urlsplit(url).query))
        return {"hourly": {"time": ["20:00"], "precipitation_probability": [0]}}

    for name in ("calendar_list", "weather_forecast"):
        assert _filter_direct_safe_read_arguments(name, args)["duration_minutes"] == minutes
    handler = _build_weather_forecast_handler(network)
    result = handler(ToolInvocation("時", "weather_forecast", "web:time", args, flow_context=context))
    assert result.status == "completed", result.error
    preview = _weather_forecast_preview(result.output)
    assert len(preview["hourly"]) == 1
    end = start + timedelta(minutes=minutes)
    assert datetime.fromisoformat(preview["requested_window"]["end"]) == end
    count = int(queries[0]["forecast_hours"][0])
    tz = ZoneInfo("Asia/Kathmandu" if zone == "auto" else zone)
    first = start.astimezone(tz).replace(minute=0).astimezone(UTC)
    last = first + timedelta(hours=count - 1)
    assert end <= last < end + timedelta(hours=2 if zone == "auto" else 1)
    assert first + timedelta(hours=TimeWindow.elapsed(context, minutes).hourly_samples(tz, include_end_sample=False)) >= end
    for bad in ({"duration_minutes": 10081}, {"hourly_hours": 2}, {"duration_minutes": False}):
        assert handler(ToolInvocation("時", "weather_forecast", "web:time", args | bad)).status == "failed"
    assert len(queries) == 1


@given(count=st.integers(25, 170))
def test_duration_view_keeps_endpoints_for_longer_windows(count):
    rows = [{"time": i, "temperature_f": i} for i in range(count)]
    output = {"hourly": rows, "requested_window": {"end": "2026-12-21T01:00Z"}}
    assert _weather_forecast_preview(output)["hourly"] == rows
