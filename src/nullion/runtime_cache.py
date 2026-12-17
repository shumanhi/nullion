"""Shared hot and persistent cache helpers for Nullion runtime work."""

from __future__ import annotations

from copy import deepcopy
from functools import wraps
from weakref import ref
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import hashlib
import json
import logging
import os
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any

from cachetools import TLRUCache, TTLCache, cached

from nullion.latency_tracing import latency_span
from nullion.sqlite_connections import sqlite_connection


logger = logging.getLogger(__name__)

_CACHE_TABLE = "runtime_cache"
_HOT_CACHE_MAX_ENTRIES = 256
_HOT_CACHE = TLRUCache(_HOT_CACHE_MAX_ENTRIES, ttu=lambda _key, row, now: now + row["lifetime"])
_HOT_CACHE_LOCK = threading.RLock()


@dataclass(frozen=True, slots=True)
class RuntimeCacheResult:
    value: Any | None
    hit: bool
    source: str = "miss"
    elapsed_ms: float = 0.0


def _now() -> datetime:
    return datetime.now(UTC)


def _runtime_db_path(db_path: str | Path | None = None) -> Path:
    if db_path is not None:
        candidate = Path(db_path).expanduser()
    else:
        raw = os.environ.get("NULLION_CHECKPOINT_PATH")
        if raw:
            candidate = Path(raw).expanduser()
        else:
            home = Path(str(os.environ.get("NULLION_HOME") or Path.home() / ".nullion")).expanduser()
            candidate = home / "runtime.db"
    if candidate.suffix.lower() not in {".db", ".sqlite", ".sqlite3"}:
        candidate = candidate.with_name("runtime.db")
    return candidate


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in sorted(value.items(), key=lambda pair: str(pair[0]))}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if isinstance(value, (set, frozenset)):
        return sorted((_json_safe(item) for item in value), key=repr)
    if hasattr(value, "value"):
        return str(getattr(value, "value"))
    return str(value)


def _json_dumps(value: Any) -> str:
    return json.dumps(_json_safe(value), sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def cache_key(namespace: str, key_parts: Any, *, version: str = "v1", signature: Any | None = None) -> str:
    payload = {
        "namespace": str(namespace),
        "version": str(version),
        "key": _json_safe(key_parts),
        "signature": _json_safe(signature),
    }
    return hashlib.sha256(_json_dumps(payload).encode("utf-8")).hexdigest()


def _hot_get(key, *, ttl_seconds):
    row = _HOT_CACHE.get(key)
    if row is None:
        return None
    if ttl_seconds and ttl_seconds > 0 and time.monotonic() - row["created"] >= ttl_seconds:
        return None
    return RuntimeCacheResult(deepcopy(row["value"]), True, "hot")


def _hot_set(key, value, *, namespace, lifetime, age=0):
    with _HOT_CACHE_LOCK:
        _HOT_CACHE[key] = {"namespace": namespace, "value": value,
                           "created": time.monotonic() - age, "lifetime": lifetime}


def _hot_key(cache_id, db_path):
    # The same process can host independent runtimes, including staging and tests.
    return (_runtime_db_path(db_path).absolute(), cache_id)


def _ensure_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {_CACHE_TABLE} (
            cache_id TEXT PRIMARY KEY,
            namespace TEXT NOT NULL,
            version TEXT NOT NULL,
            key_json TEXT NOT NULL,
            signature_json TEXT,
            value_json TEXT NOT NULL,
            persistent INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            accessed_at TEXT NOT NULL,
            expires_at TEXT,
            hit_count INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    conn.execute(f"CREATE INDEX IF NOT EXISTS idx_runtime_cache_namespace ON {_CACHE_TABLE} (namespace)")
    conn.execute(f"CREATE INDEX IF NOT EXISTS idx_runtime_cache_expires ON {_CACHE_TABLE} (expires_at)")


def _prune_namespace(conn: sqlite3.Connection, namespace: str, *, max_entries: int | None) -> None:
    if not max_entries or max_entries <= 0:
        return
    rows = conn.execute(
        f"""
        SELECT cache_id FROM {_CACHE_TABLE}
        WHERE namespace = ?
        ORDER BY accessed_at DESC, updated_at DESC
        LIMIT -1 OFFSET ?
        """,
        (namespace, int(max_entries)),
    ).fetchall()
    stale = [(str(row[0]),) for row in rows]
    if stale:
        conn.executemany(f"DELETE FROM {_CACHE_TABLE} WHERE cache_id = ?", stale)


def get_json(
    namespace: str,
    key_parts: Any,
    *,
    version: str = "v1",
    signature: Any | None = None,
    ttl_seconds: int | None = None,
    persistent: bool = True,
    db_path: str | Path | None = None,
) -> RuntimeCacheResult:
    with latency_span("nullion.cache.get", namespace=namespace, persistent=persistent):
        started = time.perf_counter()
        cache_id = cache_key(namespace, key_parts, version=version, signature=signature)
        hot_key = _hot_key(cache_id, db_path)
        with _HOT_CACHE_LOCK:
            hot = _hot_get(hot_key, ttl_seconds=ttl_seconds)
            if hot is not None:
                return RuntimeCacheResult(hot.value, True, hot.source, (time.perf_counter() - started) * 1000)
        if not persistent:
            return RuntimeCacheResult(None, False, "miss", (time.perf_counter() - started) * 1000)
        target = _runtime_db_path(db_path)
        try:
            with sqlite_connection(str(target), timeout=1) as conn:
                _ensure_table(conn)
                row = conn.execute(
                    f"SELECT value_json, expires_at, updated_at FROM {_CACHE_TABLE} WHERE cache_id = ?",
                    (cache_id,),
                ).fetchone()
                if row is None:
                    return RuntimeCacheResult(None, False, "miss", (time.perf_counter() - started) * 1000)
                now = _now()
                try:
                    updated = datetime.fromisoformat(row[2])
                    age = max(0, (now - (updated if updated.tzinfo else updated.replace(tzinfo=UTC))).total_seconds())
                    lifetime = float("inf")
                    if row[1]:
                        expires = datetime.fromisoformat(row[1])
                        lifetime = ((expires if expires.tzinfo else expires.replace(tzinfo=UTC)) - now).total_seconds()
                except (TypeError, ValueError):
                    return RuntimeCacheResult(None, False, "invalid", (time.perf_counter() - started) * 1000)
                if lifetime <= 0 or (ttl_seconds and ttl_seconds > 0 and age >= ttl_seconds):
                    return RuntimeCacheResult(None, False, "expired", (time.perf_counter() - started) * 1000)
                value = json.loads(str(row[0]))
                conn.execute(
                    f"UPDATE {_CACHE_TABLE} SET accessed_at = ?, hit_count = hit_count + 1 WHERE cache_id = ?",
                    (_now().isoformat(), cache_id),
                )
                _hot_set(hot_key, deepcopy(value), namespace=namespace, lifetime=lifetime, age=age)
                return RuntimeCacheResult(value, True, "persistent", (time.perf_counter() - started) * 1000)
        except Exception:
            logger.debug("runtime cache get failed namespace=%s", namespace, exc_info=True)
            return RuntimeCacheResult(None, False, "error", (time.perf_counter() - started) * 1000)


def set_json(
    namespace: str,
    key_parts: Any,
    value: Any,
    *,
    version: str = "v1",
    signature: Any | None = None,
    ttl_seconds: int | None = None,
    persistent: bool = True,
    db_path: str | Path | None = None,
    max_entries: int | None = None,
) -> None:
    with latency_span("nullion.cache.set", namespace=namespace, persistent=persistent):
        cache_id = cache_key(namespace, key_parts, version=version, signature=signature)
        safe_value = _json_safe(value)
        _hot_set(_hot_key(cache_id, db_path), safe_value, namespace=namespace,
                 lifetime=ttl_seconds if ttl_seconds and ttl_seconds > 0 else float("inf"))
        if not persistent:
            return
        target = _runtime_db_path(db_path)
        now = _now()
        expires_at = (now + timedelta(seconds=ttl_seconds)).isoformat() if ttl_seconds and ttl_seconds > 0 else None
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            with sqlite_connection(str(target), timeout=1) as conn:
                _ensure_table(conn)
                conn.execute(
                f"""
                INSERT OR REPLACE INTO {_CACHE_TABLE}
                    (cache_id, namespace, version, key_json, signature_json, value_json,
                     persistent, created_at, updated_at, accessed_at, expires_at, hit_count)
                VALUES (
                    ?,
                    ?,
                    ?,
                    ?,
                    ?,
                    ?,
                    1,
                    COALESCE((SELECT created_at FROM {_CACHE_TABLE} WHERE cache_id = ?), ?),
                    ?,
                    ?,
                    ?,
                    COALESCE((SELECT hit_count FROM {_CACHE_TABLE} WHERE cache_id = ?), 0)
                )
                """,
                (
                    cache_id,
                    namespace,
                    version,
                    _json_dumps(cache_id if namespace.startswith("stable_context.") else key_parts),
                    _json_dumps(signature) if signature is not None else None,
                    _json_dumps(safe_value),
                    cache_id,
                    now.isoformat(),
                    now.isoformat(),
                    now.isoformat(),
                    expires_at,
                    cache_id,
                ),
            )
                _prune_namespace(conn, namespace, max_entries=max_entries)
        except Exception:
            logger.debug("runtime cache set failed namespace=%s", namespace, exc_info=True)


def invalidate_namespace(namespace: str, *, db_path: str | Path | None = None) -> None:
    _invalidate(namespace, db_path, nested=False)


def invalidate_prefix(prefix: str, *, db_path: str | Path | None = None) -> None:
    _invalidate(prefix, db_path, nested=True)


def _invalidate(namespace, db_path, *, nested):
    target = _runtime_db_path(db_path)
    scope = target.absolute() if db_path is not None else None
    with _HOT_CACHE_LOCK:
        for key, row in list(_HOT_CACHE.items()):
            if scope is not None and key[0] != scope:
                continue
            name = row["namespace"]
            if name == namespace or (nested and name.startswith(namespace + ".")):
                _HOT_CACHE.pop(key, None)
    if not target.exists():
        return
    try:
        with sqlite_connection(str(target), timeout=1) as conn:
            _ensure_table(conn)
            where = "namespace = ?"
            args = [namespace]
            if nested:
                where += " OR instr(namespace, ?) = 1"
                args.append(namespace + ".")
            conn.execute(f"DELETE FROM {_CACHE_TABLE} WHERE {where}", args)
    except Exception:
        logger.debug("runtime cache invalidation failed namespace=%s", namespace, exc_info=True)


def clear_hot_cache() -> None:
    with _HOT_CACHE_LOCK:
        _HOT_CACHE.clear()


def prompt_settings_signature(settings: object | None) -> tuple[object, ...]:
    if settings is None:
        return ("none",)
    model = getattr(settings, "model", None)
    provider_bindings = tuple(
        sorted(
            (
                str(getattr(binding, "capability", "") or ""),
                str(getattr(binding, "provider", "") or ""),
            )
            for binding in (getattr(settings, "provider_bindings", ()) or ())
        )
    )
    return (
        tuple(getattr(settings, "enabled_plugins", ()) or ()),
        provider_bindings,
        tuple(getattr(settings, "enabled_skill_packs", ()) or ()),
        str(getattr(settings, "workspace_root", "") or ""),
        tuple(getattr(settings, "allowed_roots", ()) or ()),
        str(getattr(settings, "web_session_allow_duration", "") or ""),
        str(getattr(model, "provider", "") or ""),
        str(getattr(model, "openai_model", "") or ""),
        str(getattr(model, "anthropic_model", "") or ""),
        str(getattr(model, "openai_base_url", "") or ""),
        str(getattr(model, "reasoning_effort", "") or ""),
        bool(str(getattr(model, "openai_api_key", "") or "").strip()),
        bool(str(getattr(model, "anthropic_api_key", "") or "").strip()),
        bool(str(getattr(model, "codex_refresh_token", "") or "").strip()),
        *(getattr(settings, flag, None) for flag in (
            "web_access_enabled", "web_search_enabled", "terminal_access_enabled", "image_generation_enabled")),
    )


def registry_cached(build):
    """Cache immutable projections only for versioned registries with identity semantics."""
    @cached(cache=TTLCache(maxsize=32, ttl=60), lock=_HOT_CACHE_LOCK)
    def project(registry_ref, revision):
        return build(registry_ref())

    @wraps(build)
    def resolve(registry):
        revision = getattr(registry, "registry_revision", None)
        if type(revision) is not int or type(registry).__eq__ is not object.__eq__:
            return build(registry)
        try:
            identity = ref(registry)
            hash(identity)
        except TypeError:
            return build(registry)
        return project(identity, revision)

    resolve.cache_clear = project.cache_clear
    return resolve


def registered_tool_discovery_contracts(specs) -> list[dict[str, object]]:
    """Small opt-in capability facts, projected from authoritative tool schemas."""
    contracts = []
    for spec in specs:
        selected = getattr(spec, "discovery_parameters", ()) or ()
        schema = getattr(spec, "input_schema", None)
        if not selected or not isinstance(schema, dict):
            continue
        properties = schema.get("properties", {})
        if not isinstance(properties, dict):
            continue
        parameters = {}
        for name in selected:
            prop = properties.get(name)
            if not isinstance(prop, dict):
                continue
            # No nested schemas, arbitrary connector payloads or credentials.
            facts = {key: prop[key] for key in
                     ("type", "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "default")
                     if key in prop and type(prop[key]) in {str, int, float, bool}}
            if facts:
                parameters[name] = facts
        if parameters:
            contracts.append({"tool_name": spec.name,
                "description": str(getattr(spec, "description", ""))[:240],
                "capability_tags": list(getattr(spec, "capability_tags", ()) or ()),
                "parameters": parameters,
                "required_parameters": list(schema.get("required", ()))})
    return contracts


@registry_cached
def tool_registry_signature(tool_registry):
    """Share a digest of available tools, approval metadata and opt-in discovery fields."""
    try:
        definitions = tool_registry.list_tool_definitions()
    except Exception:
        try:
            specs = tool_registry.list_specs()
            definitions = [
                {
                    "name": getattr(spec, "name", ""),
                    "description": getattr(spec, "description", ""),
                    "capability_tags": tuple(getattr(spec, "capability_tags", ()) or ()),
                    "side_effect_class": getattr(
                        getattr(spec, "side_effect_class", None),
                        "value",
                        "",
                    ),
                    "risk_level": getattr(
                        getattr(spec, "risk_level", None),
                        "value",
                        "",
                    ),
                    "requires_approval": bool(getattr(spec, "requires_approval", False)),
                }
                for spec in specs
            ]
        except Exception:
            return (type(tool_registry).__name__, "unavailable")
    try:
        discovery_contracts = registered_tool_discovery_contracts(tool_registry.list_specs())
    except (AttributeError, TypeError):
        discovery_contracts = []
    return cache_key("tool_schema", (definitions, discovery_contracts))
