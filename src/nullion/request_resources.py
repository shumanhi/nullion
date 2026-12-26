"""Own transient tool resources across all recovery passes of one request."""
from contextlib import contextmanager
from contextvars import ContextVar
from functools import wraps
import logging
from uuid import uuid4

from nullion.latency_phases import log_slow_step

logger = logging.getLogger(__name__)
_scope = ContextVar("request_resource_scope", default=None)


def current_request_resource_scope() -> str | None:
    return _scope.get()


@contextmanager
def pinned_runtime_store(runtime):
    """Pin the store across nested tool calls and the final receipt."""
    lock = getattr(runtime, "_active_request_lock", None)
    if lock is None:
        yield getattr(runtime, "store", None)
        return
    with lock:
        runtime._active_requests += 1
        runtime._request_generation += 1
        store = runtime.store
    try:
        yield store
    finally:
        with lock:
            runtime._active_requests -= 1


def request_resource_scope(function):
    """Release request-owned resources on every exit, independently of Code Mode."""
    @wraps(function)
    def wrapped(runtime, *args, **kwargs):
        if _scope.get() is not None:
            return function(runtime, *args, **kwargs)
        owner = "request:" + uuid4().hex
        from nullion.runtime_store import observe_runtime_records

        token = _scope.set(owner)
        try:
            with pinned_runtime_store(runtime) as store, observe_runtime_records(store):
                return function(runtime, *args, **kwargs)
        finally:
            try:
                registry = getattr(runtime, "active_tool_registry", None)
                cleanup = getattr(registry, "run_cleanup_hooks", None)
                if callable(cleanup):
                    with log_slow_step("close_request_resources"):
                        cleanup(scope_id=owner)
            except Exception:
                logger.warning("Request resource cleanup failed for %s", owner, exc_info=True)
            finally:
                _scope.reset(token)
    return wrapped
