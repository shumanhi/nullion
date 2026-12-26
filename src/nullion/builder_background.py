"""Bounded in-process background execution for Builder reflection."""

from __future__ import annotations

from collections.abc import Callable
import logging
import queue
from collections import Counter
import threading

from nullion.runtime_home import integer_setting

logger = logging.getLogger(__name__)

_LOCK = threading.Lock()
_QUEUE: queue.Queue[tuple[str, Callable[[], None], object]] | None = None
_DRAIN = threading.Condition()
_PENDING: Counter[int] = Counter()
_WORKERS_STARTED = 0
_SLOTS: threading.BoundedSemaphore | None = None
TURN_MEMORY_CAPTURE = "chat-turn-memory-capture"


def _max_workers() -> int:
    return integer_setting("NULLION_BUILDER_BACKGROUND_WORKERS", 1, minimum=1)


def _pending_limit() -> int:
    return integer_setting("NULLION_BUILDER_BACKGROUND_PENDING_LIMIT", 2, minimum=1)


def _worker_loop() -> None:
    while True:
        task_queue = _QUEUE
        if task_queue is None:
            return
        label, worker, runtime = task_queue.get()
        try:
            worker()
        except Exception:
            logger.debug("Builder background task failed: %s", label, exc_info=True)
        finally:
            _release_slot(label)
            _finished(runtime)
            task_queue.task_done()
            # Do not retain the last request and its model on an idle worker.
            del worker, runtime


def _finished(runtime):
    with _DRAIN:
        _PENDING[id(runtime)] -= 1
        if not _PENDING[id(runtime)]:
            del _PENDING[id(runtime)]
            _DRAIN.notify_all()


def wait_builder_tasks(runtime, *, timeout):
    """Drain only this instance, including jobs waiting for an available worker."""
    with _DRAIN:
        return _DRAIN.wait_for(lambda: not _PENDING[id(runtime)], timeout)


def _ensure_workers() -> None:
    global _QUEUE, _SLOTS, _WORKERS_STARTED
    if _QUEUE is None:
        _QUEUE = queue.Queue()
    if _SLOTS is None:
        _SLOTS = threading.BoundedSemaphore(_pending_limit())
    while _WORKERS_STARTED < _max_workers():
        _WORKERS_STARTED += 1
        thread = threading.Thread(
            target=_worker_loop,
            name=f"nullion-builder-{_WORKERS_STARTED}",
            daemon=True,
        )
        thread.start()


def _acquire_slot(label: str) -> bool:
    with _LOCK:
        _ensure_workers()
        slots = _SLOTS
        if slots is None:
            return False
        # Consent and preference captures queue behind existing work. They
        # must not be silently dropped or create one new thread per turn.
        return label == TURN_MEMORY_CAPTURE or slots.acquire(blocking=False)


def _release_slot(label: str) -> None:
    if label == TURN_MEMORY_CAPTURE:
        return
    slots = _SLOTS
    if slots is not None:
        try:
            slots.release()
        except ValueError:
            pass


def schedule_builder_background_task(label: str, worker: Callable[[], None], *, runtime=None) -> bool:
    """Submit non-user-visible Builder work without blocking the reply path."""

    normalized_label = str(label or "builder").strip() or "builder"
    if not _acquire_slot(normalized_label):
        logger.info("Builder background queue full; skipping task label=%s", normalized_label)
        return False
    task_queue = _QUEUE
    if task_queue is None:
        _release_slot(normalized_label)
        return False
    with _DRAIN:
        _PENDING[id(runtime)] += 1
    try:
        task_queue.put_nowait((normalized_label, worker, runtime))
    except Exception:
        _finished(runtime)
        _release_slot(normalized_label)
        logger.debug("Unable to queue Builder background task: %s", normalized_label, exc_info=True)
        return False
    return True


__all__ = ["schedule_builder_background_task", "wait_builder_tasks"]
