"""Calendar timestamps are validated before either provider adapter is called."""
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from hypothesis import example, given, settings, strategies as st
from pytest import MonkeyPatch

from nullion import tools
from nullion.tools import ToolInvocation
from tests.test_calendar_review_evidence import connector


def handlers(monkeypatch):
    native_calls = []
    def native(start, end, limit):
        native_calls.append((start, end, limit))
        return []
    connected, connector_calls = connector(monkeypatch, [{"items": []}])
    return [(tools._build_calendar_list_handler(native), native_calls), (connected, connector_calls)]


@settings(max_examples=25, deadline=None)
@given(start=st.datetimes(min_value=datetime(2000, 1, 1), max_value=datetime(2030, 1, 1), timezones=st.timezones()),
       seconds=st.integers(min_value=1, max_value=14 * 86400))
def test_aware_calendar_windows_preserve_bounds_across_adapters(start, seconds):
    end = start.astimezone(UTC) + timedelta(seconds=seconds)
    args = {"provider_id": "fixture", "start": start.isoformat(), "end": end.isoformat()}
    with MonkeyPatch.context() as monkeypatch:
        for handler, calls in handlers(monkeypatch):
            result = handler(ToolInvocation("read", "calendar_list", "web:window", args))
            assert result.status == "completed", result.error
            assert len(calls) == 1
            assert result.output["start"] == args["start"]
            assert result.output["end"] == args["end"]


@settings(max_examples=25, deadline=None)
@example(value="2026-12-14", field="start")
@given(value=st.one_of(st.none(), st.integers(), st.booleans(), st.sampled_from([
    "", "2000-01-01", "2000-01-01T00:00:00", "2000-02-30T00:00:00Z", "invalid", "2000-01-01T00:00:00+25:00"])),
       field=st.sampled_from(("start", "end")))
def test_invalid_calendar_bounds_never_reach_a_provider(value, field):
    args = {"provider_id": "fixture", "start": "2000-01-01T00:00:00Z", "end": "2000-01-02T00:00:00Z", field: value}
    with MonkeyPatch.context() as monkeypatch:
        for handler, calls in handlers(monkeypatch):
            result = handler(ToolInvocation("invalid", "calendar_list", "web:window", args))
            assert result.status == "failed"
            assert not calls
            assert result.output.get("executed") is not True
            if isinstance(value, str) and value:
                assert result.output["validation"]["code"] == "invalid_calendar_window"
                assert result.output["recovery"]["argument_constraints"]["properties"][field]["format"] == "date-time"


@given(seconds=st.integers(min_value=0, max_value=86400))
def test_empty_or_reversed_windows_do_not_read(seconds):
    start = datetime(2000, 1, 2, tzinfo=UTC)
    args = {"provider_id": "fixture", "start": start.isoformat(), "end": (start - timedelta(seconds=seconds)).isoformat()}
    with MonkeyPatch.context() as monkeypatch:
        for handler, calls in handlers(monkeypatch):
            result = handler(ToolInvocation("reversed", "calendar_list", "web:window", args))
            assert result.status == "failed" and not calls
            assert result.output["validation"]["invalid_fields"] == ["end"]



@example(today=datetime(2026, 12, 19), zone="America/New_York")
@example(today=datetime(2026, 12, 20), zone="America/New_York")
@example(today=datetime(2026, 3, 8), zone="America/New_York")
@example(today=datetime(2026, 11, 1), zone="America/New_York")
@given(today=st.datetimes(min_value=datetime(2001, 1, 1), max_value=datetime(2040, 1, 1)),
       zone=st.sampled_from(["America/New_York", "Europe/Paris", "Asia/Kathmandu", "UTC"]))
def test_this_weekend_tracks_local_week_and_dst(today, zone):
    now = today.replace(tzinfo=ZoneInfo(zone))
    start, end = map(datetime.fromisoformat, tools._calendar_relative_bounds("this_weekend", now))
    assert start.date().isocalendar()[:2] == now.date().isocalendar()[:2]
    assert start.weekday() == 5 and end.weekday() == 0
    assert end.date() == start.date() + timedelta(days=2)
    for bound in (start, end):
        assert bound.astimezone(now.tzinfo).time() == datetime.min.time()


@settings(max_examples=15, deadline=None)
@given(window=st.sampled_from(["today", "tomorrow", "next_7_days", "this_week", "next_week",
                               "this_weekend", "next_weekend"]))
def test_relative_windows_on_both_adapters(window):
    with MonkeyPatch.context() as patch:
        patch.setattr("nullion.preferences.time_presentation_context", lambda: {"timezone": "America/New_York"})
        for handler, calls in handlers(patch):
            result = handler(ToolInvocation("r", "calendar_list", "web:window", {"provider_id": "fixture", "window": window}))
            assert result.status == "completed" and len(calls) == 1
            assert (result.output["start"], result.output["end"]) == tools._calendar_relative_bounds(
                window, datetime.now(ZoneInfo("America/New_York")))


@given(args=st.sampled_from([{"window": []}, {"window": "unknown"}, {"window": "today", "start": "bad"},
                              {"window": "today", "page_token": "opaque"}, {"window": None}]))
def test_ambiguous_relative_window_never_reads(args):
    with MonkeyPatch.context() as patch:
        for handler, calls in handlers(patch):
            result = handler(ToolInvocation("r", "calendar_list", "web:window", args))
            assert result.status == "failed" and not calls


def test_relative_window_is_frozen_for_continuation(monkeypatch):
    handler, calls = connector(monkeypatch, [{"items": [], "nextPageToken": "page2"}, {"items": []}])
    first = handler(ToolInvocation("1", "calendar_list", "web:calendar", {"provider_id":"fixture","window":"this_weekend"}))
    second = handler(ToolInvocation("2", "calendar_list", "web:calendar", first.output["next_page_request"]))
    assert second.status == "completed"
    assert calls[1]["params"] == {**calls[0]["params"], "pageToken": "page2"}


@given(zone=st.sampled_from(["America/New_York", "UTC", "Asia/Kathmandu"]),
       window=st.sampled_from(["this_weekend", "this_week", "tomorrow"]))
def test_local_weekdays_exclude_monday_after_weekend(zone, window):
    from nullion.read_delivery import calendar_day_labels

    now = datetime(2026, 12, 19, 12, tzinfo=ZoneInfo(zone))
    start, end = tools._calendar_relative_bounds(window, now)
    with MonkeyPatch.context() as patch:
        patch.setattr("nullion.preferences.time_presentation_context", lambda: {"timezone": zone})
        labels = calendar_day_labels(tools.ToolResult("read", "calendar_list", "completed",
            {"start": start, "end": end}))
        assert labels[-1] == "Sunday, December 20, 2026 (2026-12-20)"
        assert len(labels) == {"this_weekend": 2, "this_week": 7, "tomorrow": 1}[window]


@given(status=st.sampled_from(["failed", "completed"]), value=st.one_of(st.none(), st.integers(), st.text()))
def test_missing_dates_cannot_become_agenda_instructions(status, value):
    from nullion.read_delivery import calendar_day_labels
    assert calendar_day_labels(tools.ToolResult("read", "calendar_list", status, {"start": value})) == ()


@given(hour=st.integers(0, 23))
def test_display_weekday_follows_local_day(hour):
    from nullion.read_delivery import _calendar_event_time

    start = datetime(2026, 12, 20, hour, tzinfo=UTC)
    row = {"start": {"dateTime": start.isoformat()}, "end": {"dateTime": (start + timedelta(hours=1)).isoformat()}}
    with MonkeyPatch.context() as patch:
        patch.setattr("nullion.preferences.time_presentation_context", lambda *a: {
            "timezone": "America/New_York", "time_format":"24h", "date_format":"YYYY-MM-DD"})
        assert _calendar_event_time(row).startswith("Saturday, December 19" if hour < 5 else "Sunday, December 20")


@given(bad=st.sampled_from([{}, {"start": "invalid"}, None, {"start": {"date": "bad"}}]))
def test_calendar_writer_times_follow_their_record_indices(bad):
    from nullion.read_delivery import calendar_agenda_context

    event = {"summary": "private notes", "start": {"dateTime": "2026-12-20T14:00:00-05:00"},
             "end": {"dateTime": "2026-12-20T15:00:00-05:00"}}
    with MonkeyPatch.context() as patch:
        patch.setattr("nullion.preferences.time_presentation_context", lambda *a: {
            "timezone": "America/New_York", "time_format": "12h", "date_format":"YYYY-MM-DD"})
        note = calendar_agenda_context(tools.ToolResult("events", "calendar_list", "completed", {
            "start": "2026-12-19T00:00:00-05:00", "end": "2026-12-21T00:00:00-05:00",
            "results": [bad, event]}))
        assert "results[0]" not in note and "private notes" not in note
        assert "results[1]: Sunday, December 20, 2026, 2:00 PM" in note


@settings(max_examples=18, deadline=None)
@given(minutes=st.integers(1, 10080), offset=st.integers(-120, 120))
def test_elapsed_window_shared_by_calendar_adapters(minutes, offset):
    stamp = datetime(2026, 11, 1, 6, tzinfo=UTC) + timedelta(minutes=offset)
    context = {"request_time_context": {"accepted_at_utc": stamp.isoformat()}}
    with MonkeyPatch.context() as monkeypatch:
        for handler, calls in handlers(monkeypatch):
            args = {"provider_id": "fixture", "duration_minutes": minutes}
            result = handler(ToolInvocation("時", "calendar_list", "web:window", args, flow_context=context))
            assert result.status == "completed", result.error
            assert datetime.fromisoformat(result.output["start"]) == stamp
            assert datetime.fromisoformat(result.output["end"]) == stamp + timedelta(minutes=minutes)
            for bad in ({"start": stamp.isoformat()}, {"page_token": "x"}, {"duration_minutes": 0}):
                assert handler(ToolInvocation("時", "calendar_list", "web:window", args | bad)).status == "failed"
            assert len(calls) == 1


@given(window=st.sampled_from(["today", "tomorrow", "this_weekend"]))
@settings(deadline=None)
def test_retry_uses_original_calendar_day(window):
    from nullion.chat_operator import _filter_direct_safe_read_arguments
    args = {"window": window, "provider_id": "fixture"}
    selected = _filter_direct_safe_read_arguments("calendar_list", args)
    assert selected.items() >= args.items()
    stamp = datetime.fromisoformat("2026-12-20T04:59Z")
    with MonkeyPatch.context() as patch:
        patch.setattr("nullion.preferences.time_presentation_context", lambda: {"timezone": "America/New_York"})
        for handler, calls in handlers(patch):
            result = handler(ToolInvocation("r", "calendar_list", "web:test", selected,
                flow_context={"request_time_context": {"accepted_at_utc": stamp.isoformat()}}))
            assert (result.output["start"], result.output["end"]) == tools._calendar_relative_bounds(
                window, stamp.astimezone(ZoneInfo("America/New_York")))
