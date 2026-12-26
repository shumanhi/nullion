"""Opt-in, reply-local timing and provider usage."""

from collections.abc import Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from functools import wraps
from threading import Lock
from time import perf_counter


USAGE_KEYS = ("input_tokens", "cached_input_tokens", "cache_write_tokens", "output_tokens", "total_tokens", "reasoning_tokens")
BROWSER_METRICS = frozenset({
    *USAGE_KEYS, *(key + "_reported_calls" for key in USAGE_KEYS),
    "model_calls", "capture_ms", "model_ms", "usage_reported_calls", "planner_input_chars",
    "evidence_input_chars", "scoped_planner_calls", "reused_captures", "attach_attempts", "attach_ms",
    "navigation_controls", "decision_errors", "decision_repairs", "unconfirmed_dispatches",
    "stagehand_attached", "stagehand_attach_ms", "stagehand_observations", "stagehand_targets",
    "stagehand_proposals", "stagehand_shared_browser", "stagehand_unavailable",
})


def response_usage(response) -> Mapping:
    if isinstance(response, Mapping):
        usage = response.get("usage")
        completion = response.get("completion")
        if not usage and isinstance(completion, Mapping):
            usage = completion.get("usage")
        if isinstance(usage, Mapping):
            return usage
    return {}


def total_tokens(usage: Mapping) -> int | None:
    """The provider's own total, or its input and output counts, or nothing."""
    total = usage.get("total_tokens")
    if type(total) is not int:
        counts = (usage.get("input_tokens"), usage.get("output_tokens"))
        total = sum(counts) if all(type(count) is int and count >= 0 for count in counts) else None
    return total if type(total) is int and total >= 0 else None


def record_browser_usage(metrics: dict, usage: Mapping) -> None:
    """Record provider counts separately from turn totals, including explicit zeros."""
    for key in USAGE_KEYS:
        value = usage.get(key)
        if type(value) is int and value >= 0:
            metrics[key] = metrics.get(key, 0) + value
            count = key + "_reported_calls"
            metrics[count] = metrics.get(count, 0) + 1
    metrics["usage_reported_calls"] = metrics.get("input_tokens_reported_calls", 0)


def browser_read_performance(pages, documents):
    """Only fresh layout and listing calls belong to this read."""
    from collections import Counter

    counts = Counter()
    for rows, field_name in ((pages, "layout_discovery"), (documents, "listing_extraction")):
        for row in rows:
            if row.get("reused_from"):
                continue
            metrics = row.get(field_name) or {}
            if metrics.get("model_calls"):
                counts.update({key: metrics[key] for key in BROWSER_METRICS if key in metrics})
    return dict(counts)


@dataclass
class TurnPerformance:
    started: float = field(default_factory=perf_counter)
    total_tokens: int = 0
    cached_tokens: int = 0
    cached_prompts: int = 0
    cache_reported: bool = False
    usage_missing: bool = False
    cache_missing: bool = False
    lock: Lock = field(default_factory=Lock)

    def record(self, usage: Mapping) -> None:
        with self.lock:
            total = total_tokens(usage)
            if total is not None:
                self.total_tokens += total
            else:
                self.usage_missing = True
            cached = usage.get("cached_input_tokens")
            if type(cached) is int and cached >= 0:
                self.cache_reported = True
                self.cached_tokens += cached
                self.cached_prompts += int(cached > 0)
            else:
                self.cache_missing = True

    def footer(self) -> str:
        seconds = perf_counter() - self.started
        minutes, remainder = divmod(round(seconds, 1), 60)
        duration = f"{int(minutes)}m {remainder:.1f}s" if minutes else f"{remainder:.1f}s"
        with self.lock:
            tokens = f"{self.total_tokens:,}+" if self.usage_missing and self.total_tokens else (
                "unavailable" if self.usage_missing else f"{self.total_tokens:,}")
            cached = f"{self.cached_prompts:,} ({self.cached_tokens:,} cached input tokens)"
            if self.cache_missing:
                cached = f"{cached} reported, some calls unreported" if self.cache_reported else "unavailable"
            return f"_Performance · {duration} · Total tokens {tokens} · Cached prompts {cached}_"


_current = ContextVar[TurnPerformance | None]("turn_performance", default=None)


def current_turn_performance() -> TurnPerformance | None:
    return _current.get()


@contextmanager
def bind_turn_performance(measurement: TurnPerformance | None):
    token = _current.set(measurement)
    try:
        yield measurement
    finally:
        _current.reset(token)


def measure_turn_performance():
    return bind_turn_performance(TurnPerformance())


def measure_model_usage(create):
    """Record each response once, including calls made outside the agent graph."""
    @wraps(create)
    def measured(*args, **kwargs):
        measurement = _current.get()
        if measurement is None:
            return create(*args, **kwargs)
        try:
            response = create(*args, **kwargs)
        except BaseException:
            measurement.record({})
            raise
        measurement.record(response_usage(response))
        return response
    return measured
