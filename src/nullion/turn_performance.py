"""Time and provider usage of one request. The reply shows them when the chat asks for it."""

from collections.abc import Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
import json
import logging
from functools import wraps
from threading import Lock
from time import perf_counter

logger = logging.getLogger(__name__)


USAGE_KEYS = ("input_tokens", "cached_input_tokens", "cache_write_tokens", "output_tokens", "total_tokens", "reasoning_tokens")
BROWSER_METRICS = frozenset({
    *USAGE_KEYS, *(key + "_reported_calls" for key in USAGE_KEYS),
    "model_calls", "request_checks", "request_check_wait_ms", "capture_ms", "model_ms", "usage_reported_calls", "planner_input_chars",
    "evidence_input_chars", "scoped_planner_calls", "reused_captures", "attach_attempts", "attach_ms",
    "navigation_controls", "decision_errors", "decision_repairs", "targets_not_offered", "unconfirmed_dispatches",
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


def estimated_input_tokens(request: Mapping) -> int:
    """Roughly what a request holds, for a call whose provider reported nothing. Files and images are left out."""
    def without_media(value, key=None):
        if isinstance(value, Mapping):
            return {name: without_media(item, name) for name, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [without_media(item) for item in value]
        media = isinstance(value, bytes) or isinstance(value, str) and (key == "data" or value.startswith("data:"))
        return "" if media else value

    parts = {name: without_media(request[name]) for name in ("system", "messages", "tools") if request.get(name)}
    if not parts:
        return 0
    return len(json.dumps(parts, ensure_ascii=False, separators=(",", ":"), default=str).encode()) // 4


def _was_refused(error: BaseException) -> bool:
    """A provider that turns a request down does not run it."""
    status = getattr(error, "status_code", None)
    return type(status) is int and 400 <= status < 500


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
    calls: int = 0
    estimated_tokens: int = 0
    shown: bool = True
    running: dict = field(default_factory=dict)
    earlier: list = field(default_factory=list)
    lock: Lock = field(default_factory=Lock)

    def begin(self, request: Mapping) -> object:
        """Know of a call before it ends. One that outlives its reply still belongs to the total."""
        call = object()
        with self.lock:
            self.calls += 1
            self.running[call] = request
        return call

    def refused(self, call: object) -> None:
        with self.lock:
            self.running.pop(call, None)

    def record(self, usage: Mapping, call: object = None) -> None:
        with self.lock:
            request = self.running.pop(call, None)
            total = total_tokens(usage)
            if total is not None:
                self.total_tokens += total
            else:
                self.usage_missing = True
                self.estimated_tokens += estimated_input_tokens(request or {})
            cached = usage.get("cached_input_tokens")
            if type(cached) is int and cached >= 0:
                self.cache_reported = True
                self.cached_tokens += cached
                self.cached_prompts += int(cached > 0)
            else:
                self.cache_missing = True

    def include(self, earlier: "TurnPerformance | None") -> None:
        """Count the calls made for this request before its own measurement began, also those still running."""
        if earlier is not None and earlier is not self:
            self.earlier.append(earlier)

    def _snapshot(self) -> "TurnPerformance":
        """Everything counted up to now, with a call that is still running estimated."""
        with self.lock:
            seen = replace(self, lock=Lock(), running={}, earlier=[], estimated_tokens=self.estimated_tokens
                           + sum(map(estimated_input_tokens, self.running.values())))
        for part in [part._snapshot() for part in self.earlier]:
            for name in ("total_tokens", "cached_tokens", "cached_prompts", "calls", "estimated_tokens"):
                setattr(seen, name, getattr(seen, name) + getattr(part, name))
            for name in ("cache_reported", "usage_missing", "cache_missing"):
                setattr(seen, name, getattr(seen, name) or getattr(part, name))
        return seen

    def totals(self) -> dict[str, int]:
        """What the reply shows, as numbers. Everything beyond the providers' own counts is under estimated."""
        seen = self._snapshot()
        return {"model_calls": seen.calls, "total_tokens": seen.total_tokens + seen.estimated_tokens,
                "estimated_tokens": seen.estimated_tokens, "cached_input_tokens": seen.cached_tokens}

    def visible_footer(self) -> str | None:
        return self.footer() if self.shown else None

    def footer(self) -> str:
        seconds = perf_counter() - self.started
        minutes, remainder = divmod(round(seconds, 1), 60)
        duration = f"{int(minutes)}m {remainder:.1f}s" if minutes else f"{remainder:.1f}s"
        seen = self._snapshot()
        tokens = f"about {seen.total_tokens + seen.estimated_tokens:,}" if seen.estimated_tokens else (
            f"{seen.total_tokens:,}+" if seen.usage_missing and seen.total_tokens else (
                "unavailable" if seen.usage_missing else f"{seen.total_tokens:,}"))
        cached = f"{seen.cached_prompts:,} ({seen.cached_tokens:,} cached input tokens)"
        if seen.cache_missing:
            cached = f"{cached} reported, some calls unreported" if seen.cache_reported else "unavailable"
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


def measure_turn_performance(*, shown: bool = True):
    return bind_turn_performance(TurnPerformance(shown=shown))


def with_performance(text: str, footer: str | None) -> str:
    """The one way the line gets under a chat reply, a planned task or a job report."""
    return f"{text.rstrip()}\n\n{footer}" if text.strip() and footer else text


def without_performance(text: str) -> str:
    """The reply as it was written, without the line that `with_performance` put under it."""
    body, line, footer = text.rstrip().rpartition("\n\n_Performance · ")
    return body if line and footer.endswith("_") and "\n" not in footer else text


@contextmanager
def measured_turn(runtime, *, shown: bool, conversation_id, turn_id, earlier: TurnPerformance | None = None):
    """Measure all work for one reply and keep its total. Jobs keep theirs with the record of the run."""
    with measure_turn_performance(shown=shown) as measurement:
        measurement.include(earlier)
        yield measurement
    record_turn_usage(runtime, measurement, conversation_id=conversation_id, turn_id=turn_id)


def record_turn_usage(runtime, measurement: TurnPerformance, *, conversation_id, turn_id) -> None:
    """Keep the shown total with the request's other timings, numbers only."""
    from datetime import UTC, datetime
    from uuid import uuid4

    from nullion.latency_tracing import keeps_detailed_records

    store = getattr(runtime, "store", None)
    add_event = getattr(store, "add_conversation_event", None)
    if not (measurement.calls and callable(add_event) and keeps_detailed_records()):
        return
    event = {"event_id": f"turn-usage:{uuid4().hex}", "event_type": "conversation.turn_usage",
             "conversation_id": str(conversation_id or ""), "turn_id": turn_id,
             "created_at": datetime.now(UTC).isoformat(), **measurement.totals()}
    add_event(event)
    path = getattr(runtime, "checkpoint_path", None)
    if path is None:
        return
    # The turn itself was saved before its total was known, and nothing else saves this chat again.
    from nullion.runtime_persistence import checkpoint_runtime_conversation_events

    try:
        checkpoint_runtime_conversation_events(store, path, conversation_events=(event,), timeout_seconds=0.25)
    except Exception:
        # A busy database never holds up the reply. A later save of this chat still includes the total.
        logger.warning("The token total of a reply could not be saved yet", exc_info=True)


def measure_model_usage(create):
    """Record each response once, including calls made outside the agent graph."""
    @wraps(create)
    def measured(*args, **kwargs):
        measurement = _current.get()
        if measurement is None:
            return create(*args, **kwargs)
        call = measurement.begin(kwargs)
        try:
            response = create(*args, **kwargs)
        except BaseException as error:
            if _was_refused(error):
                measurement.refused(call)
            else:
                measurement.record({}, call)
            raise
        measurement.record(response_usage(response), call)
        return response
    return measured
