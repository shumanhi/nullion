"""Resolve elapsed requests once, independently of any provider's sampling convention."""
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo


def duration_schema():
    return {"type": "integer", "minimum": 1,
            "description": "For a duration from now, use this field alone for the time range. "
                           "Supply elapsed minutes (3 hours = 180), never a row count."}


def request_time(flow_context):
    clock = (flow_context or {}).get("request_time_context") or {}
    stamp = clock.get("accepted_at_utc")
    start = datetime.fromisoformat(stamp) if stamp else datetime.now(UTC)
    if start.utcoffset() is None:
        raise ValueError("Expected an absolute request time")
    return start.astimezone(UTC)


@dataclass(frozen=True)
class TimeWindow:
    start: datetime
    end: datetime

    @classmethod
    def elapsed(cls, flow_context, minutes):
        if type(minutes) is not int or minutes < 1:
            raise ValueError("Expected a positive integer duration in minutes")
        start = request_time(flow_context)
        return cls(start, start + timedelta(minutes=minutes))

    def hourly_samples(self, zone: ZoneInfo | None, *, include_end_sample: bool) -> int:
        """Count from the current local hour, with an endpoint for backward-looking fields."""
        hour = timedelta(hours=1)
        if zone is None:
            # Auto-resolved locations can be offset by a fractional hour.
            phase = hour - timedelta.resolution
        else:
            local = self.start.astimezone(zone)
            phase = local - local.replace(minute=0, second=0, microsecond=0)
        whole, remainder = divmod(self.end - self.start + phase, hour)
        return whole + bool(remainder) + include_end_sample
