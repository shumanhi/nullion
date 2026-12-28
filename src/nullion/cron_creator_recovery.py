"""Recover missing cron creators from correlated first-party runtime records."""
from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path

from nullion.chat_row_encryption import read_chat_rows
from nullion.crons import _CRON_COLLECTION, _CRON_DELETED_MARKER, _CRON_TABLE, _normalized_cron_creator
from nullion.runtime_persistence import runtime_store_file_lock
from nullion.sqlite_connections import sqlite_connection
from nullion.users import load_user_registry


def _timestamp(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        stamp = datetime.fromisoformat(value)
    except ValueError:
        return None
    return stamp.astimezone(UTC) if stamp.tzinfo else None


def _created_cron_receipts(connection, path: Path) -> dict[str, set[str]]:
    rows = connection.execute("""
        SELECT payload FROM conversation_events
        WHERE collection = 'conversation_events'
          AND json_extract(payload, '$.event_type') = 'conversation.chat_turn'
    """)
    receipts = defaultdict(set)
    for event in read_chat_rows(path, (payload for payload, in rows)):
        results = event.get("tool_results")
        for tool in results if isinstance(results, list) else ():
            if not isinstance(tool, dict) or tool.get("tool_name") != "create_cron" or tool.get("status") != "completed":
                continue
            output = tool.get("output")
            receipt = output.get("action_receipt") if isinstance(output, dict) else None
            if not isinstance(receipt, dict) or receipt.get("action") != "created" or receipt.get("object_type") != "cron":
                continue
            invocation_id, job_id = tool.get("invocation_id"), output.get("id")
            if (isinstance(invocation_id, str) and invocation_id and isinstance(job_id, str) and job_id
                    and job_id == receipt.get("object_id")):
                receipts[invocation_id].add(job_id)
    return receipts


def _creator_candidates(connection, path: Path, jobs: dict[str, datetime], users_path: Path) -> dict[str, str]:
    evidence_tables = connection.execute("""
        SELECT count(*) FROM sqlite_master
        WHERE type = 'table' AND name IN ('conversation_events', 'runtime_events')
    """).fetchone()[0]
    if evidence_tables != 2:
        return {}
    receipts = _created_cron_receipts(connection, path)
    if not receipts:
        return {}
    rows = connection.execute("""
        SELECT json_extract(payload, '$.payload.invocation_id'),
               json_extract(payload, '$.payload.principal_id'),
               json_extract(payload, '$.actor'),
               json_extract(payload, '$.created_at')
        FROM runtime_events
        WHERE collection = 'events'
          AND json_extract(payload, '$.event_type') = 'tool.invocation.completed'
          AND json_extract(payload, '$.payload.tool_name') = 'create_cron'
          AND json_extract(payload, '$.payload.status') = 'completed'
    """)
    users = load_user_registry(path=users_path).users
    active_users = {f"user:{user.user_id}": user.user_id for user in users if user.active}
    admin_id = next(user.user_id for user in users if user.role == "admin")
    candidates = defaultdict(set)
    for invocation_id, principal, actor, recorded_at in rows:
        job_ids = receipts.get(invocation_id, ())
        if len(job_ids) != 1:
            continue
        job_id = next(iter(job_ids))
        created_at = jobs.get(job_id)
        finished_at = _timestamp(recorded_at)
        if not created_at or not finished_at or not timedelta(0) <= finished_at - created_at <= timedelta(minutes=1):
            continue
        # Historical platform handles can be reassigned. Use only the stable
        # registry principal or the built-in single-operator principal aliases.
        creator = None
        if isinstance(principal, str) and principal == actor:
            if principal in {"operator", "telegram_chat"} or (principal.startswith("web:") and principal[4:]):
                creator = admin_id
            else:
                creator = active_users.get(principal)
        candidates[job_id].add(creator)
    return {job_id: next(iter(actors)) for job_id, actors in candidates.items()
            if len(actors) == 1 and None not in actors}


def recover_cron_creators(
    path: str | Path, *, apply: bool = False, users_path: str | Path | None = None,
) -> dict[str, int]:
    """Preview or atomically backfill verified creator IDs on existing cron rows."""
    target = Path(path).expanduser().resolve(strict=True)
    registry_path = Path(users_path).expanduser() if users_path is not None else target.with_name("users.json")
    lock = runtime_store_file_lock(target, timeout_seconds=5) if apply else nullcontext()
    uri = target.as_uri() + ("?mode=rw" if apply else "?mode=ro")
    with lock, sqlite_connection(uri, uri=True, timeout=5) as connection:
        connection.execute("BEGIN IMMEDIATE" if apply else "BEGIN")
        rows = connection.execute(
            f"SELECT item_key, payload FROM {_CRON_TABLE} WHERE collection = ?", (_CRON_COLLECTION,),
        )
        jobs = {}
        for item_key, payload in rows:
            job = json.loads(payload)
            if not job.get(_CRON_DELETED_MARKER):
                jobs[item_key] = job
        missing = {job_id: stamp for job_id, job in jobs.items()
                   if not _normalized_cron_creator(job.get("creator_user_id")) and job.get("id") == job_id
                   and (stamp := _timestamp(job.get("created_at"))) is not None}
        recovered = _creator_candidates(connection, target, missing, registry_path) if missing else {}
        if apply:
            now = datetime.now(UTC).isoformat()
            for job_id, creator in recovered.items():
                connection.execute(
                    f"""UPDATE {_CRON_TABLE}
                        SET payload = json_set(payload, '$.creator_user_id', ?), updated_at = ?
                        WHERE collection = ? AND item_key = ?""",
                    (creator, now, _CRON_COLLECTION, job_id),
                )
        recorded = sum(_normalized_cron_creator(job.get("creator_user_id")) is not None for job in jobs.values())
        return {
            "jobs_in_scope": len(jobs),
            "already_attributed": recorded,
            "recoverable": len(recovered),
            "unresolved": len(jobs) - recorded - len(recovered),
            "applied": len(recovered) if apply else 0,
        }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path, help="Path to the runtime SQLite database")
    parser.add_argument("--apply", action="store_true", help="Write only verified creator IDs")
    parser.add_argument("--users-file", type=Path, help="User registry for the target database (defaults to its sibling users.json)")
    args = parser.parse_args()
    print(json.dumps(recover_cron_creators(args.database, apply=args.apply, users_path=args.users_file), indent=2))


if __name__ == "__main__":
    main()
