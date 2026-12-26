"""User-facing projections of native read receipts."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from math import isfinite
from typing import TYPE_CHECKING, Mapping
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

if TYPE_CHECKING:
    from nullion.tools import ToolResult


@dataclass(frozen=True, slots=True)
class ReadPresentation:
    text: str
    # Only an exhaustive projection can finish an explicitly scoped direct
    # read. These pointers bind that result to the compatible outcome.
    complete_evidence: tuple[str, ...] = ()
    requires_direct_scope: bool = False
    # A bounded, richer projection for recovery from retained native results.
    retained_text: str | None = None
    # A structured result can be useful on citation failure even when the
    # model did not describe the request as a direct read.
    citation_partial_without_direct_scope: bool = False


def retained_read_spec(registry, name):
    """Look up an observed read's schema even if recovery retired the tool."""
    while registry is not None:
        try:
            spec = registry.get_spec(name)
        except (KeyError, AttributeError):
            registry = getattr(registry, '_delegate', None)
        else:
            return spec if getattr(spec.side_effect_class, 'value', None) == 'read' else None
    return None


def retained_native_read_findings(results, registry):
    """Project current-run evidence through each native tool's public renderer."""
    findings = []
    for result in reversed(results):
        if (result.status != 'completed' or result.error
                or (result.response_requirements or {}).get('_retained_observation')):
            continue
        spec = retained_read_spec(registry, result.tool_name)
        if spec is None or not spec.read_presentation:
            continue
        presentation = spec.read_presentation(result)
        if presentation and not presentation.requires_direct_scope:
            text = presentation.retained_text or presentation.text
            if text not in findings:
                findings.append(text)
        if len(findings) == 3:
            break
    return list(reversed(findings))


def has_current_account_reads(results, registry):
    return any(row.status == 'completed' and not row.error
               and not any((row.response_requirements or {}).get(key)
                           for key in ('_retained_observation', '_native_reused_observation'))
               and (spec := retained_read_spec(registry, row.tool_name)) is not None
               and 'account_read' in spec.capability_tags for row in results)


def _source_label(value: object) -> str:
    from nullion.artifacts import literal_attachment_text
    from nullion.redaction import redact_text

    return literal_attachment_text(redact_text(' '.join(str(value or '').split()))[:180])


def present_current_weather(result: ToolResult) -> ReadPresentation | None:
    output = result.output
    if output.get('show_current_summary') is not True:
        return None
    current = output.get('current') or {}
    location = output.get('location') or {}
    name = _source_label(location.get('name'))
    conditions = _source_label(current.get('summary'))
    temperature = current.get('temperature_2m')
    if (not name or not conditions or type(current.get('weather_code')) is not int
            or type(temperature) not in (float, int)
            or not isfinite(temperature) or (output.get('units') or {}).get('temperature') != 'fahrenheit'):
        return None
    try:
        observed = datetime.fromisoformat(current.get('time', ''))
        tz = ZoneInfo(location.get('timezone', ''))
    except (TypeError, ValueError, ZoneInfoNotFoundError):
        return None
    from nullion.preferences import format_user_datetime

    observed = observed.replace(tzinfo=tz) if observed.tzinfo is None else observed.astimezone(tz)
    as_of = format_user_datetime(observed, timezone_name=tz.key)
    return ReadPresentation(
        f'**{name}** · {temperature:g}°F · {conditions}\n\nObserved {as_of} · Open-Meteo',
        ('/location/name', '/current/temperature_2m', '/current/summary', '/current/time'),
        requires_direct_scope=True,
    )


def present_cron_inventory(result: ToolResult) -> ReadPresentation | None:
    output = result.output
    rows = output.get('crons')
    scope = output.get('inventory_scope') or {}
    attribution = output.get('creator_attribution') or {}
    if (not isinstance(rows, list) or output.get('matched_count') != len(rows)
            or output.get('offset') != 0 or output.get('has_more') is not False
            or scope.get('workspace_scope') != 'one_workspace'
            or scope.get('target_id')
            or attribution.get('filter') != 'all' or output.get('query')
            or any(not isinstance(row, Mapping) or type(row.get('enabled')) is not bool for row in rows)):
        return None
    from nullion.chat_text import ReplySection, UserMessage, render_user_message
    from nullion.crons import schedule_for_list

    def line(row):
        name = _source_label(row.get('display_name') or row.get('name') or 'Untitled scheduled task')
        timing = _source_label(schedule_for_list(str(row.get('schedule_description') or '')))
        if not timing and row['enabled'] and (following := _source_label(row.get('next_run_description'))):
            timing = f'Next: {following}'
        return f'{name} · {timing}' if timing else name

    on, off = ([line(row) for row in rows if row['enabled'] is state] for state in (True, False))
    count = f'{len(rows)} scheduled task' + ('' if len(rows) == 1 else 's')
    title = ('You have no scheduled tasks' if not rows else f'You have {count}, {len(on)} on and {len(off)} off' if on and off
             else f'You have {count}, turned {"on" if on else "off"}' if len(rows) == 1 else f'You have {count}, all turned {"on" if on else "off"}')
    # One count through both groups, so a follow-up can name a task by its number.
    groups = ((('On', on, 1), ('Off', off, len(on) + 1)) if on and off else (('', on or off, 1),))
    text = render_user_message(UserMessage(kind='scheduled', title=title, sections=tuple(section for heading, names, first in groups for section in (
        ReplySection(heading=heading), ReplySection(lines=tuple(f'{number}. {name}' for number, name in enumerate(names, first)))))))
    return ReadPresentation(text, ('/matched_count', '/inventory_version'),
                            requires_direct_scope=True)


def calendar_day_labels(result: ToolResult) -> tuple[str, ...]:
    """Give the agenda writer verified local weekdays, excluding the upper boundary."""
    if result.tool_name != "calendar_list" or result.status != "completed" or result.error:
        return ()
    from nullion.preferences import time_presentation_context

    output = result.output
    if not isinstance(output, Mapping):
        return ()
    try:
        zone = ZoneInfo(time_presentation_context()["timezone"])
        start, end = (datetime.fromisoformat(output[key]) for key in ("start", "end"))
        if not start.tzinfo or not end.tzinfo or end <= start:
            return ()
        first = start.astimezone(zone).date()
        last = (end - timedelta(microseconds=1)).astimezone(zone).date()
    except (ValueError, TypeError, KeyError, OverflowError, ZoneInfoNotFoundError):
        return ()
    if (last - first).days > 6:
        return ()
    return tuple((first + timedelta(days=i)).strftime("%A, %B %d, %Y (%Y-%m-%d)")
                 for i in range((last - first).days + 1))


def _calendar_event_time(row: Mapping) -> str:
    from nullion.preferences import format_user_datetime, time_presentation_context

    def instant(part: Mapping) -> datetime:
        parsed = datetime.fromisoformat(str(part['dateTime']).replace('Z', '+00:00'))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=ZoneInfo(str(part['timeZone'])))

    start, end = row.get('start'), row.get('end')
    if not isinstance(start, Mapping) or not isinstance(end, Mapping):
        return ''
    try:
        if 'date' in start and 'date' in end:
            first = date.fromisoformat(str(start['date']))
            last = date.fromisoformat(str(end['date'])) - timedelta(days=1)
            if last >= first:
                days = first.isoformat() if last == first else f'{first.isoformat()} through {last.isoformat()}'
                return f'{days} (all day)'
        if 'dateTime' in start and 'dateTime' in end:
            first_time, last_time = instant(start), instant(end)
            if last_time >= first_time:
                zone = ZoneInfo(time_presentation_context()["timezone"])
                day = first_time.astimezone(zone).strftime("%A")
                return f'{day}, {format_user_datetime(first_time, date_style="long")} to {format_user_datetime(last_time)}'
    except (ValueError, KeyError, OverflowError, ZoneInfoNotFoundError):
        pass
    return ''


def calendar_agenda_context(result: ToolResult) -> str:
    """Only copy parsed local times into the dated context, never provider prose."""
    days = calendar_day_labels(result)
    if not days:
        return ""
    rows = result.output.get("results")
    if not isinstance(rows, list) or not rows:
        return ""
    times = []
    for index, row in enumerate(rows[:20]):
        if isinstance(row, Mapping) and (when := _calendar_event_time(row)):
            times.append(f"results[{index}]: {when}")
    if not times:
        return ""
    return ("Verified local dates in the calendar read: " + "; ".join(days)
            + ". Use these precise dates and weekdays for the corresponding events. "
            "Copy each date as shown, without recalculating it.\n" + "\n".join(times))


def present_calendar_list(result: ToolResult) -> ReadPresentation | None:
    from nullion.chat_text import ReplySection, UserMessage, render_user_message

    output = result.output
    rows = output.get('results')
    start, end = output.get('start'), output.get('end')
    if (output.get('query') or not isinstance(rows, list)
            or any(not isinstance(row, Mapping) for row in rows)
            or output.get('result_count') != len(rows)
            or not isinstance(start, str) or not isinstance(end, str)):
        return None
    complete_window = (output.get('window_complete') is True
        and output.get('has_more') is False and not output.get('next_page_token'))
    if not rows and not complete_window:
        return None
    # Omit private descriptions, links, and IDs. Treat source titles and locations
    # as display data even if they contain line breaks or message directives.
    items, missing_time = [], False
    for row in rows[:20]:
        title = _source_label(row.get('summary') or 'Untitled event')
        location = _source_label(row.get('location'))
        when = _calendar_event_time(row)
        missing_time |= not when
        items.append(' · '.join(part for part in (title, when or 'Time unavailable', location) if part))
    complete = complete_window and len(items) == len(rows) and not missing_time
    text = render_user_message(UserMessage(
        summary='Calendar events' if items else 'No calendar events found for the requested window.',
        sections=(ReplySection(items=tuple(items)),) if items else (),
        footer='The calendar may have more events in this window.' if not complete_window or len(items) != len(rows) else '',
        kind='native_read_result'))
    return ReadPresentation(text, ('/start', '/end', '/result_count') if complete else (),
        requires_direct_scope=True)


def present_market_quote(result: ToolResult) -> ReadPresentation | None:
    from nullion.artifacts import literal_attachment_text
    from nullion.response_sanitizer import _market_quote_summary

    quotes = result.output.get('quotes')
    if not isinstance(quotes, list):
        return None
    visible = [{'price': row.get('price'), 'symbol': _source_label(str(row.get('symbol') or '').upper()),
        **{field: _source_label(row.get(field)) for field in ('name', 'exchange', 'currency', 'regular_market_time')}}
        for row in quotes if isinstance(row, Mapping)]
    text = _market_quote_summary({'quotes': visible})
    retained = _market_quote_summary({'quotes': visible}, limit=len(visible), include_as_of=True)
    if retained is None:
        return None
    if provider := _source_label(result.output.get('provider')):
        retained += f'\n\nSource: {provider}'
    if isinstance(errors := result.output.get('errors'), list):
        missing = [_source_label(row.get('symbol')) for row in errors if isinstance(row, Mapping)]
        if missing := ', '.join(dict.fromkeys(filter(None, missing))):
            retained += f'\n\nQuote unavailable: {missing}.'
    return ReadPresentation(literal_attachment_text(text or retained), retained_text=literal_attachment_text(retained),
        citation_partial_without_direct_scope=True)
