"""Startup warmup for chat surfaces.

The warmup path primes local/runtime caches only. It must not call a model,
send chat messages, checkpoint user-visible state, or write chat history.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
import importlib.util
import logging
import os
import threading
import time
from collections.abc import Callable, Iterable
from typing import Any


logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class StartupWarmupResult:
    surface: str
    ok: bool
    elapsed_ms: float
    warmed: tuple[str, ...]
    errors: tuple[str, ...] = ()


# After each part of the language data, rest this many times as long as it took, up to a second.
_WARMUP_REST_SHARE = 4
_WARMUP_REST_SECONDS = 1.0

_WARMUP_LOCK = threading.Lock()
_WARMED_KEYS: set[tuple[str, str]] = set()


def _warmup_enabled() -> bool:
    raw = os.environ.get("NULLION_CHAT_STARTUP_WARMUP", "1")
    return raw.strip().lower() not in {"0", "false", "no", "off"}


def _checkpoint_identity(runtime: object) -> str:
    checkpoint = getattr(runtime, "checkpoint_path", None)
    return str(checkpoint or id(runtime))


def _record_warmup_event(runtime: object, result: StartupWarmupResult) -> None:
    store = getattr(runtime, "store", None)
    add_event = getattr(store, "add_conversation_event", None)
    if not callable(add_event):
        return
    try:
        add_event(
            {
                "event_id": f"startup-warmup:{result.surface}:{int(time.time() * 1000)}",
                "conversation_id": f"system:{result.surface}",
                "event_type": "system.startup_warmup",
                "created_at": datetime.now(UTC).isoformat(),
                "surface": result.surface,
                "ok": result.ok,
                "elapsed_ms": result.elapsed_ms,
                "warmed": list(result.warmed),
                "errors": list(result.errors),
            }
        )
    except Exception:
        logger.debug("startup warmup event recording failed", exc_info=True)


def run_chat_startup_warmup(
    runtime: object,
    *,
    registry: object | None = None,
    settings: object | None = None,
    surface: str = "chat",
    principal_ids: Iterable[str | None] | None = None,
    context_warmers: Iterable[tuple[str, Callable[[], object]]] | None = None,
    record_event: bool = True,
) -> StartupWarmupResult:
    started_at = time.perf_counter()
    warmed: list[str] = []
    errors: list[str] = []

    def step(name: str, fn) -> None:  # noqa: ANN001
        try:
            fn()
            warmed.append(name)
        except Exception as exc:
            errors.append(f"{name}:{type(exc).__name__}")
            logger.debug("startup warmup step failed: %s", name, exc_info=True)

    step("settings", lambda: __import__("nullion.config", fromlist=["load_settings"]).load_settings())
    step("chat_history_store", lambda: __import__("nullion.chat_store", fromlist=["get_chat_store"]).get_chat_store().list_channels())

    # The shared chat context below warms the effective tool signature and
    # system context. Rebuilding an unscoped inventory here bypasses both caches.
    step(
        "connector_context",
        lambda: __import__(
            "nullion.connector_prompt_context",
            fromlist=["active_connector_provider_context_snapshot"],
        ).active_connector_provider_context_snapshot(),
    )

    def warm_chat_contexts() -> None:
        from nullion import chat_operator

        chat_operator._compact_tool_scope_awareness_prompt(registry)
        chat_operator._chat_capability_inventory_prompt(runtime, tool_registry=registry)
        chat_operator._enabled_skill_pack_index_prompt(settings)
        chat_operator._chat_delivery_contract_prompt(runtime, principal_id=None, owner_details_allowed=True)
        seen_principals: set[str] = set()
        for principal_id in principal_ids or ():
            normalized = str(principal_id or "").strip()
            if not normalized or normalized in seen_principals:
                continue
            seen_principals.add(normalized)
            chat_operator._chat_delivery_contract_prompt(
                runtime, principal_id=normalized, owner_details_allowed=not normalized.startswith("user:"))

    step("chat_context", warm_chat_contexts)

    def warm_memory_snapshot() -> None:
        from nullion import chat_operator
        from nullion.runtime_persistence import read_persisted_memory_entries

        checkpoint = getattr(runtime, "checkpoint_path", None)
        if checkpoint is not None and chat_operator._feature_enabled("NULLION_MEMORY_ENABLED"):
            # Read-only warming of the existing revision-aware snapshot cache;
            # no reinforcement, writes, owner changes or cached consent policy.
            read_persisted_memory_entries(checkpoint)

    step("memory_snapshot", warm_memory_snapshot)

    for warmer_name, warmer in tuple(context_warmers or ()):
        normalized_name = str(warmer_name or "").strip() or "context"
        if callable(warmer):
            step(f"context:{normalized_name}", warmer)

    def warm_tool_scope() -> None:
        from nullion.turn_context_policy import build_turn_tool_evidence, turn_tool_registry_for_evidence

        evidence = build_turn_tool_evidence(user_message="", conversation_result=None)
        if registry is not None:
            turn_tool_registry_for_evidence(
                registry,
                evidence=evidence,
                model_client=None,
                user_message="",
                skip_tool_scope_decision=True,
            )

    step("tool_scope", warm_tool_scope)

    step("cron_metadata", lambda: __import__("nullion.crons", fromlist=["list_crons"]).list_crons(refresh_next_runs=False))

    def warm_graph_modules() -> None:
        import nullion.artifact_workflow_graph  # noqa: F401
        import nullion.attachment_format_graph  # noqa: F401
        import nullion.task_frames  # noqa: F401
        import nullion.task_planner  # noqa: F401
        import nullion.telegram_turn_graph  # noqa: F401

    step("graph_modules", warm_graph_modules)

    def warm_research_modules() -> None:
        # Chat apps run this whole warm-up in a thread. Import in the same order as a
        # request does, because two threads that enter these packages from different
        # sides can fail each other's import.
        import nullion.research_evidence_nodes  # noqa: F401  isort: skip
        import llama_index.core.utils  # noqa: F401

        import nullion.agent_turn.provider  # noqa: F401
        import nullion.llama_research_writer  # noqa: F401
        import nullion.research_dates  # noqa: F401

    step("research_modules", warm_research_modules)

    def research_language_data():
        """The language data that the first public search would otherwise wait for, in small parts."""
        from nullion.research_dates import listing_schedule, load_date_languages, parse_research_date

        from nullion.stated_values import stated_fields

        yield from load_date_languages()
        today = datetime.now(UTC).date().isoformat()
        parse_research_date(today)
        yield
        stated_fields("4 de marzo", {})
        yield
        listing_schedule(f"{today} 19:30\nResearch", "Research")
        yield
        for module in ("scipy.sparse", "scipy.stats", "nltk"):
            # Only the last one is needed. It brings the others along when they are installed.
            # Keep this order: a request that imports them meanwhile starts with scipy.sparse too.
            if module == "nltk" or importlib.util.find_spec(module.partition(".")[0]):
                importlib.import_module(module)
            yield
        from nullion.llama_research import native_sentence_spans

        list(native_sentence_spans("One. Two."))

    def warm_research_language_data() -> None:
        started = time.perf_counter()
        for _ in research_language_data():
            # Python runs one thread at a time. Resting leaves most of it to a message that arrives now.
            time.sleep(min(_WARMUP_REST_SECONDS, _WARMUP_REST_SHARE * (time.perf_counter() - started)))
            started = time.perf_counter()

    if "research_modules" in warmed:
        # A web server waits for this function, so the slower part runs beside startup.
        threading.Thread(target=step, args=("research_language_data", warm_research_language_data),
                         name="nullion-research-warmup", daemon=True).start()

    elapsed_ms = round((time.perf_counter() - started_at) * 1000, 1)
    result = StartupWarmupResult(
        surface=str(surface or "chat"),
        ok=not errors,
        elapsed_ms=elapsed_ms,
        warmed=tuple(warmed),
        errors=tuple(errors),
    )
    if record_event:
        _record_warmup_event(runtime, result)
    logger.info(
        "chat startup warmup finished surface=%s ok=%s elapsed_ms=%.1f warmed=%s errors=%s",
        result.surface,
        result.ok,
        result.elapsed_ms,
        ",".join(result.warmed),
        ",".join(result.errors),
    )
    return result


def schedule_chat_startup_warmup(
    runtime: object,
    *,
    registry: object | None = None,
    settings: object | None = None,
    surface: str = "chat",
    principal_ids: Iterable[str | None] | None = None,
    context_warmers: Iterable[tuple[str, Callable[[], object]]] | None = None,
) -> threading.Thread | None:
    if not _warmup_enabled():
        return None
    key = (str(surface or "chat"), _checkpoint_identity(runtime))
    with _WARMUP_LOCK:
        if key in _WARMED_KEYS:
            return None
        _WARMED_KEYS.add(key)

    thread = threading.Thread(
        target=run_chat_startup_warmup,
        kwargs={
            "runtime": runtime,
            "registry": registry,
            "settings": settings,
            "surface": surface,
            "principal_ids": tuple(principal_ids or ()),
            "context_warmers": tuple(context_warmers or ()),
        },
        name=f"nullion-{surface or 'chat'}-startup-warmup",
        daemon=True,
    )
    thread.start()
    return thread


__all__ = ["StartupWarmupResult", "run_chat_startup_warmup", "schedule_chat_startup_warmup"]
