"""Compact prompt context for connector-backed skill access."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
import logging
import re
import threading
import time


logger = logging.getLogger(__name__)

_ACTIVE_CONNECTOR_APP_ID_CACHE_NAMESPACE = "connector.active_app_ids"
_ACTIVE_CONNECTOR_APP_ID_CACHE_VERSION = "v3-inventory-provenance"
_ACTIVE_CONNECTOR_APP_ID_CACHE_TTL_SECONDS = 10 * 60
_ACTIVE_CONNECTOR_APP_ID_CACHE_KEY = {"kind": "active_connector_app_ids"}
_ACTIVE_CONNECTOR_EMPTY_MEMORY_CACHE_TTL_SECONDS = 5
_ACTIVE_CONNECTOR_MEMORY_CACHE_LOCK = threading.RLock()
_PROVIDER_CONTEXT_REFRESH = threading.Lock()
_ACTIVE_CONNECTOR_APP_ID_MEMORY_CACHE: tuple[dict[str, object], ...] | None = None
_ACTIVE_CONNECTOR_APP_ID_MEMORY_CACHE_EXPIRES_AT = 0.0
_ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE: tuple[dict[str, object], ...] | None = None
_ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE_EXPIRES_AT = 0.0


def _memory_cache_ttl_seconds(value: object) -> int:
    return (
        _ACTIVE_CONNECTOR_APP_ID_CACHE_TTL_SECONDS
        if value
        else _ACTIVE_CONNECTOR_EMPTY_MEMORY_CACHE_TTL_SECONDS
    )


def _active_connector_provider_summaries(
    providers: Iterable[Mapping[str, object]],
) -> tuple[dict[str, object], ...]:
    summaries: list[dict[str, object]] = []
    for provider in providers:
        if not isinstance(provider, Mapping):
            continue
        app_ids = tuple(
            dict.fromkeys(
                str(app_id or "").strip().lower()
                for app_id in (provider.get("active_app_ids") or ())
                if str(app_id or "").strip()
            )
        )
        structured_tools = tuple(
            dict.fromkeys(
                str(tool or "").strip()
                for tool in (provider.get("structured_tools") or ())
                if str(tool or "").strip()
            )
        )
        if not app_ids and not structured_tools:
            continue
        summary: dict[str, object] = {}
        if app_ids:
            summary["active_app_ids"] = app_ids
        if provider.get("app_inventory_kind") == "supported_catalogue":
            summary["app_inventory_kind"] = "supported_catalogue"
        if structured_tools:
            summary["structured_tools"] = structured_tools[:24]
        summaries.append(summary)
    return tuple(summaries[:8])


def _set_active_connector_app_id_memory_cache(providers: Iterable[Mapping[str, object]]) -> None:
    global _ACTIVE_CONNECTOR_APP_ID_MEMORY_CACHE
    global _ACTIVE_CONNECTOR_APP_ID_MEMORY_CACHE_EXPIRES_AT
    value = _active_connector_provider_summaries(providers)
    with _ACTIVE_CONNECTOR_MEMORY_CACHE_LOCK:
        _ACTIVE_CONNECTOR_APP_ID_MEMORY_CACHE = value
        _ACTIVE_CONNECTOR_APP_ID_MEMORY_CACHE_EXPIRES_AT = time.monotonic() + _memory_cache_ttl_seconds(value)


def _get_active_connector_app_id_memory_cache() -> tuple[dict[str, object], ...] | None:
    with _ACTIVE_CONNECTOR_MEMORY_CACHE_LOCK:
        if _ACTIVE_CONNECTOR_APP_ID_MEMORY_CACHE is None:
            return None
        if time.monotonic() > _ACTIVE_CONNECTOR_APP_ID_MEMORY_CACHE_EXPIRES_AT:
            return None
        return _ACTIVE_CONNECTOR_APP_ID_MEMORY_CACHE


def _set_active_connector_provider_context_memory_cache(value: tuple[dict[str, object], ...]) -> None:
    global _ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE
    global _ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE_EXPIRES_AT
    with _ACTIVE_CONNECTOR_MEMORY_CACHE_LOCK:
        _ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE = value
        _ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE_EXPIRES_AT = (
            time.monotonic() + _memory_cache_ttl_seconds(value)
        )


def _get_active_connector_provider_context_memory_cache() -> tuple[dict[str, object], ...] | None:
    with _ACTIVE_CONNECTOR_MEMORY_CACHE_LOCK:
        if _ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE is None:
            return None
        if time.monotonic() > _ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE_EXPIRES_AT:
            return None
        return _ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE


def _active_app_ids_from_providers(providers: Iterable[Mapping[str, object]]) -> tuple[str, ...]:
    app_ids: list[str] = []
    for provider in providers:
        if not isinstance(provider, Mapping):
            continue
        for raw_app_id in provider.get("active_app_ids") or ():
            app_id = str(raw_app_id or "").strip().lower()
            if app_id and app_id not in app_ids:
                app_ids.append(app_id)
    return tuple(app_ids)


def cache_active_connector_app_ids(providers: Iterable[Mapping[str, object]]) -> None:
    provider_entries = tuple(providers)
    provider_summaries = _active_connector_provider_summaries(provider_entries)
    app_ids = _active_app_ids_from_providers(provider_entries)
    _set_active_connector_app_id_memory_cache(provider_summaries)
    try:
        from nullion import runtime_cache

        runtime_cache.set_json(
            _ACTIVE_CONNECTOR_APP_ID_CACHE_NAMESPACE,
            _ACTIVE_CONNECTOR_APP_ID_CACHE_KEY,
            [dict(summary) for summary in provider_summaries] if provider_summaries else list(app_ids),
            version=_ACTIVE_CONNECTOR_APP_ID_CACHE_VERSION,
            ttl_seconds=_ACTIVE_CONNECTOR_APP_ID_CACHE_TTL_SECONDS,
            persistent=True,
            max_entries=4,
        )
    except Exception:
        logger.debug("Could not cache active connector app ids", exc_info=True)


def cached_active_connector_app_id_providers(
    *,
    allow_persistent: bool = True,
) -> tuple[dict[str, object], ...]:
    memory_cached = _get_active_connector_app_id_memory_cache()
    if memory_cached is not None:
        return memory_cached
    if not allow_persistent:
        return ()
    try:
        from nullion import runtime_cache

        cached = runtime_cache.get_json(
            _ACTIVE_CONNECTOR_APP_ID_CACHE_NAMESPACE,
            _ACTIVE_CONNECTOR_APP_ID_CACHE_KEY,
            version=_ACTIVE_CONNECTOR_APP_ID_CACHE_VERSION,
            ttl_seconds=_ACTIVE_CONNECTOR_APP_ID_CACHE_TTL_SECONDS,
            persistent=True,
        )
    except Exception:
        return ()
    if not cached.hit or not isinstance(cached.value, list):
            _set_active_connector_app_id_memory_cache(())
            return ()
    if cached.value and all(isinstance(item, Mapping) for item in cached.value):
        provider_summaries = _active_connector_provider_summaries(
            item for item in cached.value if isinstance(item, Mapping)
        )
        _set_active_connector_app_id_memory_cache(provider_summaries)
        return provider_summaries
    app_ids = tuple(
        dict.fromkeys(str(app_id or "").strip().lower() for app_id in cached.value if str(app_id or "").strip())
    )
    provider_summaries = ({"active_app_ids": app_ids},) if app_ids else ()
    _set_active_connector_app_id_memory_cache(provider_summaries)
    if not provider_summaries:
        return ()
    return provider_summaries


def active_connector_provider_context_snapshot(
    *,
    allow_runtime_load: bool = True,
) -> tuple[dict[str, object], ...]:
    memory_cached = _get_active_connector_provider_context_memory_cache()
    if memory_cached is not None:
        return memory_cached
    if not allow_runtime_load:
        # A quiet spell must not take the known apps out of the next message. The last list still
        # describes them, and running a tool checks the connection itself.
        if _ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE:
            _refresh_provider_context_in_background()
        return _ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE or ()
    try:
        from nullion.turn_context_policy import _active_connector_provider_context, _runtime_has_active_connector_provider
    except Exception:
        return ()
    try:
        if not _runtime_has_active_connector_provider():
            _set_active_connector_provider_context_memory_cache(())
            _set_active_connector_app_id_memory_cache(())
            return ()
        providers = _active_connector_provider_context()
    except Exception:
        logger.debug("Could not load active connector provider context", exc_info=True)
        return ()

    snapshots: list[dict[str, object]] = []
    for provider in providers:
        if not isinstance(provider, Mapping):
            continue
        provider_id = str(provider.get("provider_id") or "").strip()
        if not provider_id:
            continue
        structured_tools = tuple(
            dict.fromkeys(
                str(tool or "").strip()
                for tool in (provider.get("structured_tools") or ())
                if str(tool or "").strip()
            )
        )[:12]
        active_app_ids = tuple(
            dict.fromkeys(
                str(app_id or "").strip().lower()
                for app_id in (provider.get("active_app_ids") or ())
                if str(app_id or "").strip()
            )
        )[:80]
        reference_paths = tuple(
            str(path or "").strip()
            for path in (provider.get("reference_paths") or ())
            if str(path or "").strip()
        )
        try:
            reference_path_count = int(provider.get("reference_path_count") or len(reference_paths))
        except (TypeError, ValueError):
            reference_path_count = len(reference_paths)
        snapshot: dict[str, object] = {
            "provider_id": provider_id,
            "display_name": str(provider.get("display_name") or provider_id).strip(),
            "permission_mode": str(provider.get("permission_mode") or "").strip(),
            "structured_tools": structured_tools,
        }
        skill_pack_id = str(provider.get("skill_pack_id") or "").strip()
        if skill_pack_id:
            snapshot["skill_pack_id"] = skill_pack_id
        if provider.get("app_inventory_kind") == "supported_catalogue":
            snapshot["app_inventory_kind"] = "supported_catalogue"
        if active_app_ids:
            snapshot["active_app_ids"] = active_app_ids
        if reference_path_count:
            snapshot["reference_path_count"] = reference_path_count
        if reference_paths:
            snapshot["reference_paths_sample"] = reference_paths[:12]
        snapshots.append(snapshot)
    result = tuple(snapshots[:8])
    # The prompt lists only the first apps. A name in a message is looked up among all of them.
    cache_active_connector_app_ids(providers)
    _set_active_connector_provider_context_memory_cache(result)
    return result


def _refresh_provider_context_in_background() -> None:
    if not _PROVIDER_CONTEXT_REFRESH.acquire(blocking=False):
        return

    def refresh() -> None:
        try:
            active_connector_provider_context_snapshot()
        except Exception:
            logger.debug("Could not refresh the active connector provider context", exc_info=True)
        finally:
            _PROVIDER_CONTEXT_REFRESH.release()

    try:
        threading.Thread(target=refresh, name="connector-context-refresh", daemon=True).start()
    except RuntimeError:
        _PROVIDER_CONTEXT_REFRESH.release()


def possible_app_names_hint(text: object) -> str | None:
    """Tell the main model which words may name a supported app, instead of asking another model first."""
    names = mentioned_connector_app_ids(text, _ACTIVE_CONNECTOR_APP_ID_MEMORY_CACHE or (), single_words=True)
    if not names:
        return None
    return (
        f"The current message contains the names of these supported connector apps: {', '.join(names)}. "
        "They can also be ordinary words, so go by the meaning. If the user means data or an action in that app, "
        "request connector scope with source_user_requested=true and these connector_app_ids before any website. "
        "Otherwise ignore this note."
    )


def format_active_connector_provider_context_for_prompt(
    providers: Iterable[Mapping[str, object]],
) -> str | None:
    provider_entries = tuple(providers)
    if not provider_entries:
        return None

    lines = [
        "Associated connector skill context:",
        "- These entries describe configured connector providers and installed skill-pack references. A configured gateway does not prove every supported app has a connected account.",
        "- When app_inventory_kind=supported_catalogue, active_app_ids are supported routing identifiers, not verified connected accounts. Do not ask the user to choose accounts merely because multiple apps appear in that catalogue. Use the relevant registered read tool for an unambiguous requested source; ask a numbered question only if the user selection or verified connection evidence leaves multiple relevant accounts.",
        "- If the user asks whether an external app/source/account can be accessed and that app/source appears in active_app_ids or attached reference paths, do not answer that it is unavailable merely because no first-class native tool is visible.",
        "- First request connector scope with source_user_requested=true and connector_app_ids for the matching normalized app ids when request_tool_scope is visible; then use the exposed structured account tools, skill_pack_read, and connector_request as appropriate.",
        "- If the exact access path is still unavailable or authorization is missing, say there is no direct native connector/access yet, then offer the Builder path plainly: Builder can create or save a reusable skill or connector workflow for that source once the user approves or connects the needed account. Do not substitute terminal_exec or an unrelated generic connector for external account access.",
    ]
    for provider in provider_entries:
        details = [
            f"provider_id={provider.get('provider_id')}",
            f"display_name={provider.get('display_name')}",
        ]
        if provider.get("app_inventory_kind"):
            details.append(f"app_inventory_kind={provider.get('app_inventory_kind')}")
        if provider.get("permission_mode"):
            details.append(f"permission_mode={provider.get('permission_mode')}")
        if provider.get("skill_pack_id"):
            details.append(f"skill_pack_id={provider.get('skill_pack_id')}")
        structured_tools = ", ".join(str(tool) for tool in (provider.get("structured_tools") or ()))
        if structured_tools:
            details.append(f"structured_tools=[{structured_tools}]")
        active_app_ids = ", ".join(str(app_id) for app_id in (provider.get("active_app_ids") or ()))
        if active_app_ids:
            details.append(f"active_app_ids=[{active_app_ids}]")
        reference_path_count = provider.get("reference_path_count")
        if reference_path_count:
            details.append(f"reference_path_count={reference_path_count}")
        reference_sample = ", ".join(str(path) for path in (provider.get("reference_paths_sample") or ()))
        if reference_sample:
            details.append(f"reference_paths_sample=[{reference_sample}]")
        lines.append(f"- {'; '.join(details)}")
    return "\n".join(lines)


def identifier_stands_alone(text: str, identifier: str) -> bool:
    """Whether a registered identifier stands in this lowercase text, and not as a part of another word or an address.

    Languages without spaces write their own letters right next to it, so only Latin letters and digits make it
    a part of something longer. A full stop ends a sentence, unless more follows it as in an address.
    """
    part = r"a-z0-9_\u00df-\u024f"
    return bool(re.search(rf"(?<![{part}.-]){re.escape(identifier)}(?![{part}-]|\.[{part}])", text))


def mentioned_connector_app_ids(
    text: object, providers: Iterable[Mapping[str, object]], *, single_words: bool = False,
) -> tuple[str, ...]:
    """Recognize complete registered identifiers, never natural-language fragments.

    The supported catalogue also has apps named like ordinary words, such as Make or Monday.
    A single word therefore names an app only if the caller has other evidence for it
    (`single_words`). The main model can still select any connector in its own plan.

    Aliases and intent belong to a structured scope decision. Splitting an app
    identifier turns ordinary words such as a follow-up's subject into a false
    connector request and can add inventory/classifier work to plain turns.
    """
    raw_text = str(text or "").casefold()
    mentioned: list[str] = []
    for provider in providers:
        raw_app_ids = provider.get("active_app_ids") if isinstance(provider, Mapping) else None
        for raw_app_id in raw_app_ids if isinstance(raw_app_ids, (list, tuple)) else ():
            app_id = str(raw_app_id or "").strip().casefold()
            if not app_id or app_id in mentioned or (app_id.isalpha() and not single_words):
                continue
            if identifier_stands_alone(raw_text, app_id):
                mentioned.append(app_id)
    return tuple(mentioned)


__all__ = [
    "active_connector_provider_context_snapshot",
    "cache_active_connector_app_ids",
    "cached_active_connector_app_id_providers",
    "format_active_connector_provider_context_for_prompt",
    "identifier_stands_alone",
    "mentioned_connector_app_ids",
    "possible_app_names_hint",
]
