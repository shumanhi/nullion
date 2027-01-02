"""JSON persistence helpers for RuntimeStore."""

from __future__ import annotations

from nullion.sqlite_connections import table_exists as _sqlite_table_exists
from nullion.sqlite_connections import sqlite_connection

from contextlib import closing, contextmanager
from collections.abc import Callable, Iterable, Mapping
from dataclasses import asdict, replace
from itertools import count
import json
import logging
import os
import shutil
import sqlite3
import threading
import hashlib
from time import perf_counter
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, NamedTuple

if TYPE_CHECKING:
    from nullion.runtime import PersistentRuntime

from uuid import uuid4

from cryptography.fernet import Fernet, InvalidToken
from portalocker import LOCK_EX, LOCK_NB, Lock
from portalocker.exceptions import AlreadyLocked

from nullion.approvals import ApprovalRequest, ApprovalStatus, BoundaryPermit, PermissionGrant
from nullion.audit import AuditRecord
from nullion.builder import BuilderDecisionType, BuilderProposal, BuilderProposalRecord
from nullion.chat_row_encryption import (
    UnreadableChatRow, decrypt_chat_row, encrypted_chat_sample, readable_or_stored, same_chat_row,
)
from nullion.conversation_runtime import ConversationBranchStatus, ConversationTurnDisposition
from nullion.events import Event
from nullion.saved_history import loaded_rows, saved_events, stays_on_disk
from nullion.intent import IntentCapsule, IntentState
from nullion.mini_agent_runs import MiniAgentRun, MiniAgentRunStatus
from nullion.memory import UserMemoryEntry, UserMemoryKind, memory_has_expired
from nullion.missions import (
    MissionChecklistItem,
    MissionContinuationPolicy,
    MissionRecord,
    MissionStatus,
    MissionStep,
    MissionTerminalReason,
)
from nullion.policy import BoundaryKind, BoundaryPolicyRule, PolicyMode
from nullion.progress import ProgressState, ProgressUpdate
from nullion.reminders import ReminderRecord
from nullion.suspended_turns import SuspendedTurn
from nullion.runtime_database_backup import backup_path_for as _backup_path_for
from nullion.runtime_database_backup import keep_database_private, rotate_runtime_backups as _rotate_runtime_store_backups
from nullion.runtime_store import ConversationBranch, ConversationTurn, RuntimeStore
from nullion.scheduler import ScheduleKind, ScheduledTask
from nullion.secure_storage import KeyStorageError, database_key_storage, load_or_create_fernet_key
from nullion.sentinel_escalations import EscalationStatus, SentinelEscalationArtifact
from nullion.signals import SignalRoute, SignalTarget
from nullion.skill_planner import SkillExecutionPlan
from nullion.skills import BrowserSkillSource, SiteStep, SkillRecord, SkillRevision, SkillWorkflowSignal
from nullion.task_frames import (
    TaskFrame,
    TaskFrameExecutionContract,
    TaskFrameFinishCriteria,
    TaskFrameOperation,
    TaskFrameOutputContract,
    TaskFrameStatus,
    TaskFrameTarget,
)


RUNTIME_STORE_FORMAT_VERSION = 1
SUPPORTED_RUNTIME_STORE_FORMAT_VERSIONS = frozenset({RUNTIME_STORE_FORMAT_VERSION})
RUNTIME_SQLITE_MEASURE_ENABLED = os.environ.get("NULLION_SQLITE_MEASURE", "").lower() in {"1", "true", "yes"}
RUNTIME_SQLITE_SLOW_MS = float(os.environ.get("NULLION_SQLITE_SLOW_MS", "250"))
RUNTIME_CHECKPOINT_SLOW_MS = float(os.environ.get("NULLION_RUNTIME_CHECKPOINT_SLOW_MS", "1500"))
DEFAULT_NULLION_HOME = Path.home() / ".nullion"
DEFAULT_MEMORY_KEY_PATH = DEFAULT_NULLION_HOME / "memory.key"
MEMORY_KEYCHAIN_SERVICE = "Nullion Runtime Memory Key"
MEMORY_KEYCHAIN_ACCOUNT = "runtime_memory"
_ENCRYPTED_RUNTIME_MEMORY_PREFIX = "fernet:v1:"
_MEMORY_MIGRATION_FAILURES_TABLE = "memory_migration_failures"

logger = logging.getLogger(__name__)

CheckpointFileSignature = tuple[int, int, bytes]


_HEADER_FILES: dict[str, int] = {}
_HEADER_FILES_LOCK = threading.Lock()
_HEADER_FILES_KEPT = 32


def _read_database_header(path: Path) -> tuple[os.stat_result, bytes]:
    """Read the start of a database without closing it again.

    On POSIX, closing any descriptor of a file drops all locks this process has on it. SQLite would lose
    the lock of a write that is still running in another thread, and a second process could write into it.
    """
    if os.name != "posix":
        with path.open("rb", buffering=0) as database:
            return os.fstat(database.fileno()), database.read(28)
    name = str(path)
    with _HEADER_FILES_LOCK:
        current = os.stat(path)
        descriptor = _HEADER_FILES.pop(name, None)
        if descriptor is not None and not os.path.samestat(os.fstat(descriptor), current):
            os.close(descriptor)  # The file was replaced, so nobody relies on locks on the old one.
            descriptor = None
        if descriptor is None:
            descriptor = os.open(path, os.O_RDONLY)
        _HEADER_FILES[name] = descriptor
        if len(_HEADER_FILES) > _HEADER_FILES_KEPT:  # A service has one database; only test runs have many.
            os.close(_HEADER_FILES.pop(next(iter(_HEADER_FILES))))
        return os.fstat(descriptor), os.pread(descriptor, 28, 0)


def runtime_checkpoint_file_signature(path: Path) -> CheckpointFileSignature | None:
    try:
        stat, header = _read_database_header(path)
    except FileNotFoundError:
        return None
    # SQLite rollback-journal commits increment this counter even when an
    # in-place write leaves its size and timestamp unchanged.
    counter = header[24:28] if header.startswith(b"SQLite format 3\x00") else b""
    return stat.st_mtime_ns, stat.st_size, counter


_RUNTIME_FILE_LOCK_OWNERS = threading.local()


class RuntimeStoreBusy(sqlite3.OperationalError):
    """The interprocess runtime lock outlived a bounded acquisition attempt."""

    sqlite_errorcode = sqlite3.SQLITE_BUSY
    sqlite_errorname = "SQLITE_BUSY"


class ConversationEventConflict(RuntimeError):
    """The durable predecessor of a conversation transition has changed."""


@contextmanager
def _runtime_store_file_lock(target: Path, *, timeout_seconds: float | None = None):
    target = Path(target).expanduser().resolve()
    identity = (os.getpid(), os.path.normcase(str(target)))
    owned = getattr(_RUNTIME_FILE_LOCK_OWNERS, 'paths', None)
    if owned is None:
        owned = _RUNTIME_FILE_LOCK_OWNERS.paths = set()
    if identity in owned:
        # flock ownership belongs to an open handle, not a Python thread.
        # Reopening the same lock here would wait on our own outer handle.
        # Only the outer context releases it; other threads/processes still
        # acquire the OS lock and forked children have a different identity.
        yield
        return
    lock_path = target.with_name(f".{target.name}.lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    flags = LOCK_EX if timeout_seconds is None else LOCK_EX | LOCK_NB
    lock = Lock(lock_path, mode="a+", encoding="utf-8", flags=flags,
                timeout=None if timeout_seconds is None else max(0.0, timeout_seconds),
                check_interval=0.01)
    try:
        lock.acquire()
    except AlreadyLocked as exc:
        raise RuntimeStoreBusy("database is locked") from exc
    owned.add(identity)
    try:
        yield
    finally:
        owned.discard(identity)
        lock.release()


@contextmanager
def runtime_store_file_lock(path: str | Path, *, timeout_seconds: float | None = None):
    """Share the runtime DB file lock with sidecar stores that write into it."""

    with _runtime_store_file_lock(Path(path), timeout_seconds=timeout_seconds):
        yield


@contextmanager
def runtime_store_replacement_lock(path: str | Path, *, timeout_seconds: float | None = None):
    """Keep independent SQLite writers off the database during a file swap."""

    target = Path(path).expanduser().resolve()
    # Recovery takes the checkpoint lock first. Independent writers take only
    # this lock so normal checkpoint preparation cannot delay their transaction.
    lock_options = {"timeout_seconds": timeout_seconds} if timeout_seconds is not None else {}
    with _runtime_store_file_lock(target.with_name(f"{target.name}.replacement"), **lock_options):
        yield


RUNTIME_SQLITE_SUFFIXES = frozenset({".db", ".sqlite", ".sqlite3"})

_BUILDER_PROPOSAL_FALLBACK_CREATED_AT = datetime.fromtimestamp(0, tz=UTC)


def _record_identity(record: object) -> str:
    for attr in (
        "event_id",
        "audit_id",
        "update_id",
        "run_id",
        "action_id",
        "escalation_id",
        "frame_id",
        "turn_id",
        "branch_id",
        "proposal_id",
        "skill_id",
        "task_id",
        "id",
    ):
        value = getattr(record, attr, None)
        if isinstance(value, str) and value:
            return f"{attr}:{value}"
    if isinstance(record, dict):
        for key in (
            "event_id",
            "audit_id",
            "update_id",
            "run_id",
            "action_id",
            "escalation_id",
            "frame_id",
            "turn_id",
            "branch_id",
            "proposal_id",
            "skill_id",
            "task_id",
            "id",
        ):
            value = record.get(key)
            if isinstance(value, str) and value:
                return f"{key}:{value}"
    return repr(record)


def _merge_list_records(current: list, previous: list) -> list:
    added: list = []
    if not previous:
        return added
    seen = {_record_identity(item) for item in current}
    for item in previous:
        identity = _record_identity(item)
        if identity in seen:
            continue
        current.append(item)
        added.append(item)
        seen.add(identity)
    return added


def _approval_merge_value(current: ApprovalRequest, previous: ApprovalRequest) -> ApprovalRequest:
    if previous.status is not ApprovalStatus.PENDING and (
        current.status is not previous.status or current.decided_at != previous.decided_at
    ):
        return previous
    if current.decided_at is None and previous.decided_at is not None:
        return previous
    if current.decided_at is not None and previous.decided_at is not None and previous.decided_at > current.decided_at:
        return previous
    return current


def _suspension_merge_value(current, previous):
    """A stale reviewer cannot demote an already-promoted native pause."""
    if (not current.task_id or (current.task_id, current.group_id, current.conversation_id) !=
            (previous.task_id, previous.group_id, previous.conversation_id)):
        return current
    return max((current, previous), key=lambda row: (
        row.created_at, bool(row.resume_token), row.group_revision, bool(row.delegated_group)))


def _revocable_record_merge_value(current, previous):
    current_revoked_at = getattr(current, "revoked_at", None)
    previous_revoked_at = getattr(previous, "revoked_at", None)
    if current_revoked_at is None and previous_revoked_at is not None:
        return previous
    if current_revoked_at is not None and previous_revoked_at is not None and previous_revoked_at > current_revoked_at:
        return previous
    if current_revoked_at == previous_revoked_at and isinstance(current, BoundaryPermit):
        return previous if previous.uses_remaining < current.uses_remaining else current
    return current


_MINI_AGENT_STATUS_RANK = {
    MiniAgentRunStatus.PENDING: 0,
    MiniAgentRunStatus.RUNNING: 1,
    MiniAgentRunStatus.WAITING_INPUT: 2,
    MiniAgentRunStatus.CANCELLED: 3,
    MiniAgentRunStatus.FAILED: 3,
    MiniAgentRunStatus.COMPLETED: 3,
}


def _mini_agent_status(value: object) -> MiniAgentRunStatus | None:
    if isinstance(value, MiniAgentRunStatus):
        return value
    try:
        return MiniAgentRunStatus(str(value))
    except Exception:
        return None


def _mini_agent_run_merge_value(current: MiniAgentRun, previous: MiniAgentRun) -> MiniAgentRun:
    current_status = _mini_agent_status(getattr(current, "status", None))
    previous_status = _mini_agent_status(getattr(previous, "status", None))
    if previous_status is None:
        return current
    if current_status is None:
        return previous
    current_rank = _MINI_AGENT_STATUS_RANK.get(current_status, 0)
    previous_rank = _MINI_AGENT_STATUS_RANK.get(previous_status, 0)
    if max(previous_rank, current_rank) < 3:
        # A resumed worker legitimately goes from WAITING_INPUT to RUNNING.
        old = (previous.metadata or {}).get("transition_index", 0)
        new = (current.metadata or {}).get("transition_index", 0)
        if type(old) is int and type(new) is int and old != new:
            return previous if old > new else current
    if previous_rank > current_rank:
        return previous
    if previous_rank < current_rank:
        return current
    if current.result_summary:
        return current
    if previous.result_summary:
        return previous
    return current


def _record_checkpoint_time(record: MissionRecord | SkillRecord) -> datetime:
    stamp = record.updated_at or record.created_at or datetime.min
    return stamp.replace(tzinfo=UTC) if stamp.tzinfo is None else stamp


_RESOLVED_BUILDER_PROPOSAL_STATUSES = frozenset({"accepted", "rejected", "archived"})


def _skill_version(skill: SkillRecord) -> tuple[int, datetime]:
    return skill.revision, _record_checkpoint_time(skill)


def _builder_proposal_record_time(record: BuilderProposalRecord) -> datetime:
    return record.resolved_at or record.created_at


def _builder_proposal_merge_value(
    current: BuilderProposalRecord,
    previous: BuilderProposalRecord,
) -> BuilderProposalRecord:
    current_status = str(current.status or "").strip().lower()
    previous_status = str(previous.status or "").strip().lower()
    if previous_status in _RESOLVED_BUILDER_PROPOSAL_STATUSES and current_status == "pending":
        return previous
    if current_status in _RESOLVED_BUILDER_PROPOSAL_STATUSES and previous_status == "pending":
        return current
    if _builder_proposal_record_time(previous) > _builder_proposal_record_time(current):
        return previous
    return current


def _doctor_action_merge_value(current: dict[str, object], previous: dict[str, object]) -> dict[str, object]:
    """A closed finding never opens again, and a notice that was sent stays sent."""
    from nullion.doctor_notices import CLOSED_STATUSES

    def rank(action):
        return str(action.get("status")) in CLOSED_STATUSES, str(action.get("updated_at") or "")

    winner, other = (previous, current) if rank(previous) > rank(current) else (current, previous)
    if other.get("announced_at") and not winner.get("announced_at"):
        return {**winner, "announced_at": other["announced_at"]}
    return winner


def _merge_doctor_actions(store: RuntimeStore, previous: RuntimeStore, known: frozenset[str]) -> None:
    from nullion.doctor_notices import CLOSED_STATUSES

    def closed(action):
        return str(action.get("status")) in CLOSED_STATUSES

    saved = {str(action["action_id"]): action for action in previous.doctor_actions}
    taken = set(saved) | {str(action["action_id"]) for action in store.doctor_actions}
    merged = []
    for action in store.doctor_actions:
        action_id = str(action["action_id"])
        other = saved.get(action_id)
        if other is not None and closed(action) != closed(other) and action.get("created_at") != other.get("created_at"):
            # An id comes from the content, so two processes can give it to two findings.
            if action_id in store._removed_doctor_actions:
                saved.pop(action_id)
                merged.append(action)
            elif action_id not in known:
                number = next(n for n in count(2) if f"{action_id}-{n}" not in taken)
                taken.add(f"{action_id}-{number}")
                merged.append({**action, "action_id": f"{action_id}-{number}"})
            # A known one was replaced by another process. The saved finding is added below.
        elif other is not None:
            merged.append(_doctor_action_merge_value(action, saved.pop(action_id)))
        elif action_id not in known:
            merged.append(action)
    merged.extend(action for action_id, action in saved.items() if action_id not in store._removed_doctor_actions)
    store.doctor_actions[:] = merged


def _known_doctor_actions(store: RuntimeStore, target: Path) -> frozenset[str]:
    path, known = store._saved_doctor_actions or (None, frozenset())
    return known if path == str(target.resolve()) else frozenset()


def _remember_doctor_actions(store: RuntimeStore, target: Path, action_ids) -> None:
    store._saved_doctor_actions = (str(target.resolve()), frozenset(map(str, action_ids)))


def list_saved_doctor_actions(path: str | Path) -> list[dict[str, object]]:
    """Read the findings of every process, not only those this one has loaded."""
    with sqlite_connection(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=2) as conn:
        return [json.loads(payload) for (payload,) in conn.execute(
            "SELECT payload FROM doctor_actions WHERE collection=?", ("doctor_actions",))]


def doctor_notices_since(path: str | Path, started_at: str) -> str:
    """When this database first got Doctor notices. Findings from before that were told the old way."""
    key = "doctor_notices_since"
    with sqlite_connection(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=2) as conn:
        row = conn.execute("SELECT value FROM runtime_meta WHERE key=?", (key,)).fetchone()
    if row is not None:
        return str(row[0])
    with _scoped_runtime_write(Path(path).expanduser().resolve()) as (conn, _initializing):
        conn.execute("INSERT OR IGNORE INTO runtime_meta (key,value) VALUES (?,?)", (key, started_at))
        return str(conn.execute("SELECT value FROM runtime_meta WHERE key=?", (key,)).fetchone()[0])


def mark_doctor_action_announced(path: str | Path, action_id: str, announced_at: str) -> None:
    """Note on one saved finding that its notice was sent, without touching anything else."""
    with _scoped_runtime_write(Path(path).expanduser().resolve()) as (conn, _initializing):
        row = conn.execute("SELECT payload FROM doctor_actions WHERE collection=? AND item_key=?",
                           ("doctor_actions", action_id)).fetchone()
        if row is not None:
            payload = json.dumps({**json.loads(row[0]), "announced_at": announced_at}, sort_keys=True)
            conn.execute("UPDATE doctor_actions SET payload=? WHERE collection=? AND item_key=?",
                         (payload, "doctor_actions", action_id))


def _saved_tasks(store: RuntimeStore, target: Path) -> tuple[set[str], dict[str, str]]:
    """The tasks, and the current task of each chat, that this process last read from or wrote to this database."""
    path = str(target.resolve())
    if store._saved_tasks is None or store._saved_tasks[0] != path:
        store._saved_tasks = (path, set(), {})
    return store._saved_tasks[1:]


def _remember_saved_tasks(store: RuntimeStore, target: Path, frame_ids, current: dict[str, str]) -> None:
    store._saved_tasks = (str(target.resolve()), set(frame_ids), dict(current))


def _merge_tasks(store: RuntimeStore, previous: RuntimeStore, target: Path) -> None:
    """Keep the tasks that other processes started, changed or removed since this one last read or wrote them."""
    known, known_current = _saved_tasks(store, target)
    saved, own_current = previous.task_frames, dict(store.active_task_frames)
    for frame_id in known - saved.keys():
        store.remove_task_frame(frame_id)
    for frame_id, frame in saved.items():
        own = store.task_frames.get(frame_id)
        if own is None and frame_id not in known or own is not None and frame.updated_at > own.updated_at:
            store.add_task_frame(frame)
    # The current task of a chat has no time of its own. A change made here counts, otherwise the saved one does.
    for conversation_id in {*own_current, *previous.active_task_frames, *known_current}:
        if own_current.get(conversation_id) == known_current.get(conversation_id):
            frame_id = previous.active_task_frames.get(conversation_id)
            store.set_active_task_frame_id(conversation_id, frame_id if frame_id in store.task_frames else None)


def _merge_previous_checkpoint_records(store: RuntimeStore, previous: RuntimeStore, path: Path) -> None:
    from nullion.approval_resume import request_is_over, resume_claim_saved

    # Memory is shared by running chat surfaces. Preserve committed updates and
    # deletions while overlaying only this process's actual pending mutations.
    pending_memory = {identity: store.get_user_memory_entry(identity)
                      for identity in store._dirty_memory_entry_ids}
    committed_ids = {entry.entry_id for entry in previous.list_user_memory_entries()}
    for identity in store._memory_reinforcement_only_ids - committed_ids:
        pending_memory.pop(identity, None)
        store._dirty_memory_entry_ids.discard(identity)
    store.user_facts.clear()
    store.preferences.clear()
    store.environment_facts.clear()
    for entry in previous.list_user_memory_entries():
        pending = pending_memory.get(entry.entry_id)
        # A stale recall reinforcement must not overwrite a newer semantic edit.
        def version(value):
            stamp = value.updated_at or value.created_at
            return (stamp.replace(tzinfo=UTC) if stamp.tzinfo is None else stamp.astimezone(UTC)) if stamp else datetime.min.replace(tzinfo=UTC)
        if pending is not None and version(entry) > version(pending):
            pending_memory[entry.entry_id] = entry
        if entry.entry_id not in pending_memory:
            store._user_memory_collection_for_kind(entry.kind)[entry.entry_id] = entry
    for entry in pending_memory.values():
        if entry is not None:
            store._user_memory_collection_for_kind(entry.kind)[entry.entry_id] = entry
    dict_attrs = (
        "suspended_turns",
        "approval_requests",
        "permission_grants",
        "boundary_permits",
        "boundary_policy_rules",
    )
    for attr in dict_attrs:
        current = getattr(store, attr)
        older = getattr(previous, attr)
        for key, value in older.items():
            if key not in current:
                if attr == "suspended_turns":
                    approval = store.approval_requests.get(key)
                    if key in store.suspended_turns_ended or (
                            approval is not None and approval.status is not ApprovalStatus.PENDING):
                        continue
                current[key] = value
            elif attr == "suspended_turns":
                current[key] = _suspension_merge_value(current[key], value)
            elif attr == "approval_requests":
                current[key] = _approval_merge_value(current[key], value)
            elif attr in {"permission_grants", "boundary_permits", "boundary_policy_rules"}:
                current[key] = _revocable_record_merge_value(current[key], value)
    for approval in previous.approval_requests.values():
        held = store.get_suspended_turn(approval.approval_id)
        if approval.status is ApprovalStatus.PENDING or held is None:
            continue
        saved = previous.get_suspended_turn(approval.approval_id)
        if saved is None:
            # A missing row alone can also mean that the request is not saved yet. Only a No or
            # a claimed run proves that another process has finished with it.
            if approval.approval_id not in store.approval_resumes_running and (
                    approval.status is ApprovalStatus.DENIED and not held.delegated_group
                    or approval.status is ApprovalStatus.APPROVED
                    and resume_claim_saved(store, path, approval.approval_id)):
                store.remove_suspended_turn(approval.approval_id)
        elif (approval.status is ApprovalStatus.APPROVED
                and isinstance((approval.context or {}).get("research_budget"), dict)):
            # The committed research decision also owns the exact multiplier.
            store.add_suspended_turn(saved)
    for held in store.list_suspended_turns():
        # Doctor removed it. An old copy here must not bring it back.
        if previous.get_suspended_turn(held.approval_id) is None and request_is_over(store, held):
            store.remove_suspended_turn(held.approval_id)
    for key, previous_run in getattr(previous, "mini_agent_runs", {}).items():
        current_run = store.mini_agent_runs.get(key)
        if current_run is None:
            store.mini_agent_runs[key] = previous_run
        else:
            store.mini_agent_runs[key] = _mini_agent_run_merge_value(current_run, previous_run)
    for key, previous_mission in previous.missions.items():
        mission = store.missions.get(key)
        if mission is None or _record_checkpoint_time(previous_mission) > _record_checkpoint_time(mission):
            store.add_mission(previous_mission)
    for attr in ("events", "audit_records", "doctor_signals", "doctor_recommendations"):
        _merge_list_records(getattr(store, attr), getattr(previous, attr))
    store.index_saved_conversation_events(_merge_list_records(store.conversation_events, previous.conversation_events))
    for key, previous_proposal in getattr(previous, "builder_proposals", {}).items():
        current_proposal = store.builder_proposals.get(key)
        if current_proposal is None:
            store.builder_proposals[key] = previous_proposal
        else:
            store.builder_proposals[key] = _builder_proposal_merge_value(
                current_proposal,
                previous_proposal,
            )
    for key, previous_skill in getattr(previous, "skills", {}).items():
        current_skill = store.skills.get(key)
        # A duplicate enriches a skill without changing its public revision.
        if current_skill is None or _skill_version(previous_skill) > _skill_version(current_skill):
            store.skills[key] = previous_skill
    if getattr(previous, "builder_route_observations", None):
        from nullion.builder_routes import trim_route_observations

        by_id: dict[str, dict[str, object]] = {}
        for row in [*previous.builder_route_observations, *store.builder_route_observations]:
            if not isinstance(row, dict):
                continue
            key = str(row.get("observation_id") or f"row:{len(by_id)}")
            by_id[key] = dict(row)
        store.builder_route_observations = trim_route_observations(by_id.values())

_RUNTIME_STORE_COLLECTION_KEYS = (

    "capsules",
    "events",
    "audit_records",
    "progress_updates",
    "scheduled_tasks",
    "reminders",
    "suspended_turns",
    "doctor_signals",
    "sentinel_signals",
    "sentinel_escalations",
    "approval_requests",
    "permission_grants",
    "boundary_permits",
    "boundary_policy_rules",
    "doctor_recommendations",
    "doctor_actions",
    "mini_agent_runs",
    "missions",
    "builder_proposals",
    "builder_route_observations",
    "skills",
    "user_facts",
    "preferences",
    "environment_facts",
    "skill_execution_plans",
    "task_frames",
    "active_task_frames",
    "conversation_turns",
    "conversation_branches",
    "conversation_heads",
    "conversation_commits",
    "conversation_ingress_ids",
    "conversation_events",
)

_SQLITE_RUNTIME_TABLES: dict[str, str] = {
    "capsules": "runtime_capsules",
    "events": "runtime_events",
    "audit_records": "runtime_audit_records",
    "progress_updates": "runtime_progress_updates",
    "scheduled_tasks": "reminders_crons",
    "reminders": "reminders_crons",
    "suspended_turns": "runtime_suspended_turns",
    "doctor_signals": "doctor_actions",
    "sentinel_signals": "boundary_rules",
    "sentinel_escalations": "boundary_rules",
    "approval_requests": "approvals",
    "permission_grants": "permission_grants",
    "boundary_permits": "boundary_rules",
    "boundary_policy_rules": "boundary_rules",
    "doctor_recommendations": "doctor_actions",
    "doctor_actions": "doctor_actions",
    "mini_agent_runs": "mini_agent_runs",
    "missions": "tasks_missions",
    "builder_proposals": "builder_proposals",
    "builder_route_observations": "builder_proposals",
    "skills": "runtime_skills",
    "user_facts": "memory",
    "preferences": "memory",
    "environment_facts": "memory",
    "skill_execution_plans": "runtime_skills",
    "task_frames": "tasks_missions",
    "active_task_frames": "tasks_missions",
    "conversation_turns": "conversation_events",
    "conversation_branches": "conversation_events",
    "conversation_heads": "conversation_events",
    "conversation_commits": "conversation_events",
    "conversation_ingress_ids": "conversation_events",
    "conversation_events": "conversation_events",
}
_CONVERSATION_STATE_COLLECTIONS = frozenset({
    "conversation_turns", "conversation_branches", "conversation_heads",
    "conversation_commits", "conversation_ingress_ids",
})
# Lists that only grow. A save writes what was added since the last one.
_SQLITE_HISTORY_COLLECTIONS = ("events", "audit_records", "conversation_events")
# A row that this process does not know was written by another one. It is never deleted here.
_SQLITE_APPEND_ONLY_COLLECTIONS = _CONVERSATION_STATE_COLLECTIONS | set(_SQLITE_HISTORY_COLLECTIONS)
_OPEN_CONVERSATION_TURN_STATES = frozenset({"accepted", "running", "in_progress"})

_SQLITE_TABLE_NAMES = tuple(dict.fromkeys(_SQLITE_RUNTIME_TABLES.values()))
_SQLITE_RUNTIME_COLLECTIONS_BY_TABLE = {
    table_name: tuple(
        collection
        for collection, collection_table_name in _SQLITE_RUNTIME_TABLES.items()
        if collection_table_name == table_name
    )
    for table_name in _SQLITE_TABLE_NAMES
}
_ENCRYPTED_SQLITE_COLLECTIONS = frozenset({"user_facts", "preferences", "environment_facts"})
_MERGED_SQLITE_COLLECTIONS = (
    "suspended_turns",
    "approval_requests",
    "permission_grants",
    "boundary_permits",
    "boundary_policy_rules",
    "mini_agent_runs",
    "missions",
    "task_frames",
    "active_task_frames",
    "events",
    "audit_records",
    "doctor_signals",
    "doctor_recommendations",
    "doctor_actions",
    "conversation_events",
    "builder_proposals",
    "builder_route_observations",
    "skills",
    "user_facts",
    "preferences",
    "environment_facts",
)
_CHANGE_COLLECTIONS = ("cron_changes", "tracker_changes", "reminder_changes")
_SQLITE_AUXILIARY_COLLECTIONS_BY_TABLE = {
    "reminders_crons": ("cron_jobs", *_CHANGE_COLLECTIONS),
}


def _is_sqlite_runtime_path(path: Path) -> bool:
    return path.suffix.lower() in RUNTIME_SQLITE_SUFFIXES


def _runtime_memory_key_path(db_path: Path) -> Path:
    explicit = os.environ.get("NULLION_MEMORY_KEY_PATH")
    if explicit:
        return Path(explicit).expanduser()
    if db_path.parent != DEFAULT_NULLION_HOME:
        return db_path.with_name("memory.key")
    return DEFAULT_MEMORY_KEY_PATH




def saved_memory_key(db_path: Path) -> dict[str, object]:
    """Where the key of the saved memory is, for secure_storage."""
    return dict(
        local_key_path=_runtime_memory_key_path(db_path),
        storage=database_key_storage(db_path, DEFAULT_NULLION_HOME),
        keychain_service=MEMORY_KEYCHAIN_SERVICE,
        keychain_account=MEMORY_KEYCHAIN_ACCOUNT,
        encrypted_sample=lambda: _encrypted_memory_sample(db_path),
    )


def _runtime_memory_cipher_for(db_path: Path) -> Fernet:
    return Fernet(load_or_create_fernet_key(**saved_memory_key(db_path)))


def _encrypted_memory_sample(db_path: Path) -> str | None:
    """One saved row that only the existing key opens. Rows set aside earlier can have a lost key."""
    if not db_path.exists():
        return None
    with sqlite_connection(db_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=10) as conn:
        tables = {name for name, in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "memory" not in tables:
            return None
        row = conn.execute("SELECT payload FROM memory WHERE payload LIKE ? ORDER BY rowid DESC LIMIT 1",
                           (_ENCRYPTED_RUNTIME_MEMORY_PREFIX + "%",)).fetchone()
        if row:
            return row[0].removeprefix(_ENCRYPTED_RUNTIME_MEMORY_PREFIX)
        return encrypted_chat_sample(conn)


def _encode_sqlite_runtime_payload(
    collection: str, checkpoint_path: Path, payload: dict[str, object], memory_cipher: Fernet | None = None,
) -> str:
    text = json.dumps(payload, sort_keys=True)
    if collection not in _ENCRYPTED_SQLITE_COLLECTIONS:
        return text
    cipher = memory_cipher if memory_cipher is not None else _runtime_memory_cipher_for(checkpoint_path)
    encrypted = cipher.encrypt(text.encode("utf-8")).decode("ascii")
    return _ENCRYPTED_RUNTIME_MEMORY_PREFIX + encrypted


def _encrypt_sqlite_runtime_memory_text(checkpoint_path: Path, text: str) -> str:
    encrypted = _runtime_memory_cipher_for(checkpoint_path).encrypt(text.encode("utf-8")).decode("ascii")
    return _ENCRYPTED_RUNTIME_MEMORY_PREFIX + encrypted


def _decode_sqlite_runtime_payload(
    collection: str, checkpoint_path: Path, payload: str, memory_cipher: Fernet | None = None,
) -> dict[str, object]:
    if collection not in _ENCRYPTED_SQLITE_COLLECTIONS:
        return json.loads(payload)
    if not payload.startswith(_ENCRYPTED_RUNTIME_MEMORY_PREFIX):
        raise ValueError("Runtime memory payload is not encrypted")
    encrypted = payload.removeprefix(_ENCRYPTED_RUNTIME_MEMORY_PREFIX).encode("ascii")
    cipher = memory_cipher if memory_cipher is not None else _runtime_memory_cipher_for(checkpoint_path)
    decrypted = cipher.decrypt(encrypted).decode("utf-8")
    return json.loads(decrypted)


def _new_encrypted_memory_key() -> str:
    return "encrypted:" + uuid4().hex


def _sqlite_memory_migration_failure_ddl() -> str:
    return f"""
CREATE TABLE IF NOT EXISTS {_MEMORY_MIGRATION_FAILURES_TABLE} (
    failure_id     TEXT PRIMARY KEY,
    collection     TEXT NOT NULL,
    original_key   TEXT NOT NULL,
    payload        TEXT NOT NULL,
    reason         TEXT NOT NULL,
    quarantined_at TEXT NOT NULL
);
"""


def _quarantine_sqlite_runtime_row(
    conn: sqlite3.Connection,
    *,
    checkpoint_path: Path,
    table_name: str,
    rowid: int,
    collection: str,
    item_key: str,
    payload: str,
    reason: str,
) -> None:
    """Move an unreadable runtime row aside so runtime startup can continue."""
    if table_name not in _SQLITE_TABLE_NAMES:
        raise ValueError(f"Unknown runtime table: {table_name}")
    now = datetime.now(UTC).isoformat()
    conn.execute("PRAGMA secure_delete=ON")
    conn.execute(_sqlite_memory_migration_failure_ddl())
    # A concurrent checkpoint may have replaced or renumbered this row.
    deleted = conn.execute(
        f"DELETE FROM {table_name} WHERE rowid = ? AND collection = ? AND item_key = ? AND payload = ?",
        (rowid, collection, item_key, payload),
    )
    if not deleted.rowcount:
        return
    if collection in _ENCRYPTED_SQLITE_COLLECTIONS:
        item_key = f"row:{rowid}"
    quarantine_payload = payload
    if not payload.startswith(_ENCRYPTED_RUNTIME_MEMORY_PREFIX):
        quarantine_payload = _encrypt_sqlite_runtime_memory_text(checkpoint_path, payload)
    conn.execute(
        f"""INSERT INTO {_MEMORY_MIGRATION_FAILURES_TABLE}
            (failure_id, collection, original_key, payload, reason, quarantined_at)
            VALUES (?, ?, ?, ?, ?, ?)""",
        (uuid4().hex, collection, item_key, quarantine_payload, reason, now),
    )


def migrate_sqlite_runtime_memory_payloads(path: str | Path) -> dict[str, object]:
    """Encrypt legacy plaintext memory rows before the runtime loads them.

    Valid legacy rows are rewritten in place as Fernet payloads. Malformed rows
    are encrypted into a quarantine table and removed from active memory so the
    runtime can still start and the updater can tell the user what happened.
    """
    checkpoint_path = Path(path).expanduser()
    result: dict[str, object] = {
        "attempted": False,
        "encrypted_rows": 0,
        "already_encrypted_rows": 0,
        "quarantined_rows": 0,
        "failures": [],
    }
    if not _is_sqlite_runtime_path(checkpoint_path) or not checkpoint_path.exists():
        return result

    # Web and Telegram can start together. Hold the checkpoint writer lock
    # from the rowid snapshot through cleanup, including any legacy VACUUM.
    with runtime_store_file_lock(checkpoint_path):
        return _migrate_memory_under_lock(checkpoint_path, result)


def _migrate_memory_under_lock(checkpoint_path: Path, result: dict[str, object]) -> dict[str, object]:
    with sqlite_connection(str(checkpoint_path), timeout=10) as conn:
        conn.row_factory = sqlite3.Row
        conn.executescript(_sqlite_runtime_ddl())
        rows = conn.execute(
            "SELECT rowid, collection, item_key, payload FROM memory "
            "WHERE collection IN (?, ?, ?) ORDER BY rowid",
            tuple(sorted(_ENCRYPTED_SQLITE_COLLECTIONS)),
        ).fetchall()
    if not rows:
        return result

    result["attempted"] = True
    cipher = _runtime_memory_cipher_for(checkpoint_path)
    updates: list[tuple[int, str, str, bool]] = []
    quarantines: list[tuple[int, str, str, str, str]] = []
    failures: list[dict[str, str]] = []
    for row in rows:
        rowid = int(row["rowid"])
        collection = str(row["collection"])
        item_key = str(row["item_key"])
        payload = str(row["payload"])
        if payload.startswith(_ENCRYPTED_RUNTIME_MEMORY_PREFIX):
            result["already_encrypted_rows"] = int(result["already_encrypted_rows"]) + 1
            try:
                decoded = _decode_sqlite_runtime_payload(collection, checkpoint_path, payload, cipher)
                if not isinstance(decoded, dict):
                    raise ValueError("memory payload is not a JSON object")
                # Full checkpoints already use opaque positional keys. Only
                # legacy identifying keys need to be scrubbed from disk.
                if not (item_key.startswith("encrypted:") or (
                    len(item_key) == 12 and item_key.isascii() and item_key.isdecimal()
                )):
                    updates.append((rowid, _new_encrypted_memory_key(), payload, False))
            except Exception as exc:
                reason = str(exc) or exc.__class__.__name__
                failures.append({"collection": collection, "row": str(rowid), "reason": reason})
                quarantines.append((rowid, collection, item_key, payload, reason))
            continue
        try:
            decoded = json.loads(payload)
            if not isinstance(decoded, dict):
                raise ValueError("memory payload is not a JSON object")
            updates.append((rowid, _new_encrypted_memory_key(), _encode_sqlite_runtime_payload(collection, checkpoint_path, decoded, cipher), True))
        except Exception as exc:
            reason = str(exc) or exc.__class__.__name__
            failures.append({"collection": collection, "row": str(rowid), "reason": reason})
            quarantines.append((rowid, collection, item_key, payload, reason))

    if not updates and not quarantines:
        result["failures"] = failures
        return result

    now = datetime.now(UTC).isoformat()
    with sqlite_connection(str(checkpoint_path), timeout=10) as conn:
        conn.execute("PRAGMA secure_delete=ON")
        conn.execute("BEGIN IMMEDIATE")
        for rowid, item_key, encrypted_payload, _count_encrypted in updates:
            conn.execute(
                "UPDATE memory SET item_key = ?, payload = ?, updated_at = ? WHERE rowid = ?",
                (item_key, encrypted_payload, now, rowid),
            )
        for rowid, collection, item_key, payload, reason in quarantines:
            _quarantine_sqlite_runtime_row(
                conn,
                checkpoint_path=checkpoint_path,
                table_name="memory",
                rowid=rowid,
                collection=collection,
                item_key=item_key,
                payload=payload,
                reason=reason,
            )
    with sqlite_connection(str(checkpoint_path), timeout=10) as conn:
        conn.execute("VACUUM")

    result["encrypted_rows"] = sum(1 for update in updates if update[3])
    result["quarantined_rows"] = len(quarantines)
    result["failures"] = failures
    return result


def _dt(value):
    return None if value is None else value.isoformat()



def _parse_dt(value: str | None):
    return None if value is None else datetime.fromisoformat(value)


def migrate_runtime_store_payload(payload: dict[str, object]) -> dict[str, object]:
    migrated = dict(payload)
    migrated["format_version"] = int(migrated.get("format_version", RUNTIME_STORE_FORMAT_VERSION))
    for key in _RUNTIME_STORE_COLLECTION_KEYS:
        migrated.setdefault(key, [])

    migrated_builder_proposals: list[dict[str, object]] = []
    for proposal in migrated.get("builder_proposals", []):
        if not isinstance(proposal, dict):
            migrated_builder_proposals.append(proposal)
            continue
        proposal_payload = dict(proposal)
        if proposal_payload.get("created_at") is None:
            fallback_created_at = proposal_payload.get("resolved_at") or _BUILDER_PROPOSAL_FALLBACK_CREATED_AT.isoformat()
            proposal_payload["created_at"] = fallback_created_at
        migrated_builder_proposals.append(proposal_payload)
    migrated["builder_proposals"] = migrated_builder_proposals
    return migrated



def _serialize_capsule(capsule: IntentCapsule) -> dict[str, object]:
    return {
        "capsule_id": capsule.capsule_id,
        "owner": capsule.owner,
        "goal": capsule.goal,
        "state": capsule.state.value,
        "risk_level": capsule.risk_level,
        "active_mini_agents": list(capsule.active_mini_agents),
        "pending_approval_id": capsule.pending_approval_id,
        "success_criteria": list(capsule.success_criteria),
    }



def _deserialize_capsule(payload: dict[str, object]) -> IntentCapsule:
    return IntentCapsule(
        capsule_id=str(payload["capsule_id"]),
        owner=str(payload["owner"]),
        goal=str(payload["goal"]),
        state=IntentState(str(payload["state"])),
        risk_level=str(payload["risk_level"]),
        active_mini_agents=list(payload["active_mini_agents"]),
        pending_approval_id=payload.get("pending_approval_id"),
        success_criteria=list(payload["success_criteria"]),
    )



def _serialize_event(event: Event) -> dict[str, object]:
    return {
        "event_id": event.event_id,
        "event_type": event.event_type,
        "actor": event.actor,
        "created_at": event.created_at.isoformat(),
        "payload": dict(event.payload),
    }



def _deserialize_event(payload: dict[str, object]) -> Event:
    return Event(
        event_id=str(payload["event_id"]),
        event_type=str(payload["event_type"]),
        actor=str(payload["actor"]),
        created_at=_parse_dt(str(payload["created_at"])),
        payload=dict(payload.get("payload", {})),
    )



def _serialize_audit(record: AuditRecord) -> dict[str, object]:
    return {
        "record_id": record.record_id,
        "action": record.action,
        "actor": record.actor,
        "created_at": record.created_at.isoformat(),
        "details": dict(record.details),
    }



def _deserialize_audit(payload: dict[str, object]) -> AuditRecord:
    return AuditRecord(
        record_id=str(payload["record_id"]),
        action=str(payload["action"]),
        actor=str(payload["actor"]),
        created_at=_parse_dt(str(payload["created_at"])),
        details=dict(payload.get("details", {})),
    )



def _serialize_progress(update: ProgressUpdate) -> dict[str, object]:
    return {
        "state": update.state.value,
        "message": update.message,
        "capsule_id": update.capsule_id,
    }



def _deserialize_progress(payload: dict[str, object]) -> ProgressUpdate:
    return ProgressUpdate(
        state=ProgressState(str(payload["state"])),
        message=str(payload["message"]),
        capsule_id=str(payload["capsule_id"]),
    )



def _serialize_scheduled_task(task: ScheduledTask) -> dict[str, object]:
    return {
        "task_id": task.task_id,
        "capsule_id": task.capsule_id,
        "schedule_kind": task.schedule_kind.value,
        "interval_minutes": task.interval_minutes,
        "enabled": task.enabled,
        "last_run_at": _dt(task.last_run_at),
        "failure_count": task.failure_count,
    }



def _deserialize_scheduled_task(payload: dict[str, object]) -> ScheduledTask:
    return ScheduledTask(
        task_id=str(payload["task_id"]),
        capsule_id=str(payload["capsule_id"]),
        schedule_kind=ScheduleKind(str(payload["schedule_kind"])),
        interval_minutes=int(payload["interval_minutes"]),
        enabled=bool(payload["enabled"]),
        last_run_at=_parse_dt(payload.get("last_run_at")),
        failure_count=int(payload["failure_count"]),
    )



def _serialize_reminder(reminder: ReminderRecord) -> dict[str, object]:
    return {
        "task_id": reminder.task_id,
        "chat_id": reminder.chat_id,
        "text": reminder.text,
        "due_at": reminder.due_at.isoformat(),
        "delivered_at": _dt(reminder.delivered_at),
    }



def _deserialize_reminder(payload: dict[str, object]) -> ReminderRecord:
    return ReminderRecord(
        task_id=str(payload["task_id"]),
        chat_id=str(payload["chat_id"]),
        text=str(payload["text"]),
        due_at=_parse_dt(str(payload["due_at"])),
        delivered_at=_parse_dt(payload.get("delivered_at")),
    )


def _serialize_suspended_turn(suspended_turn: SuspendedTurn) -> dict[str, object]:
    return {
        "approval_id": suspended_turn.approval_id,
        "conversation_id": suspended_turn.conversation_id,
        "chat_id": suspended_turn.chat_id,
        "message": suspended_turn.message,
        "request_id": suspended_turn.request_id,
        "message_id": suspended_turn.message_id,
        "created_at": suspended_turn.created_at.isoformat(),
        "mission_id": suspended_turn.mission_id,
        "pending_step_idx": suspended_turn.pending_step_idx,
        "messages_snapshot": suspended_turn.messages_snapshot,
        "pending_tool_calls": suspended_turn.pending_tool_calls,
        "task_id": suspended_turn.task_id,
        "group_id": suspended_turn.group_id,
        "agent_id": suspended_turn.agent_id,
        "resume_token": suspended_turn.resume_token,
        **({"group_revision": suspended_turn.group_revision} if suspended_turn.group_revision else {}),
        **({"delegated_group": suspended_turn.delegated_group} if suspended_turn.delegated_group else {}),
    }


def _saved_suspended_turn(path: Path, row: tuple[str] | None) -> SuspendedTurn | None:
    """Read one row of a transaction. A row that the key does not open can't be continued."""
    try:
        return _deserialize_suspended_turn(json.loads(decrypt_chat_row(path, row[0]))) if row else None
    except UnreadableChatRow:
        return None


def _deserialize_suspended_turn(payload: dict[str, object]) -> SuspendedTurn:
    return SuspendedTurn(
        approval_id=str(payload["approval_id"]),
        conversation_id=str(payload["conversation_id"]),
        chat_id=None if payload.get("chat_id") is None else str(payload.get("chat_id")),
        message=str(payload["message"]),
        request_id=None if payload.get("request_id") is None else str(payload.get("request_id")),
        message_id=None if payload.get("message_id") is None else str(payload.get("message_id")),
        created_at=_parse_dt(str(payload["created_at"])),
        mission_id=None if payload.get("mission_id") is None else str(payload.get("mission_id")),
        pending_step_idx=None if payload.get("pending_step_idx") is None else int(payload.get("pending_step_idx")),
        messages_snapshot=payload.get("messages_snapshot"),
        pending_tool_calls=payload.get("pending_tool_calls"),
        task_id=None if payload.get("task_id") is None else str(payload.get("task_id")),
        group_id=None if payload.get("group_id") is None else str(payload.get("group_id")),
        agent_id=None if payload.get("agent_id") is None else str(payload.get("agent_id")),
        resume_token=payload.get("resume_token") if isinstance(payload.get("resume_token"), dict) else None,
        delegated_group=payload.get("delegated_group") if isinstance(payload.get("delegated_group"), dict) else None,
        group_revision=int(payload.get("group_revision") or 0),
    )


def _serialize_signal(route: SignalRoute) -> dict[str, object]:
    return {
        "target": route.target.value,
        "reason": route.reason,
        "severity": route.severity,
        "summary": route.summary,
        "error": route.error,
        "recommendation_code": route.recommendation_code,
    }



def _deserialize_signal(payload: dict[str, object]) -> SignalRoute:
    return SignalRoute(
        target=SignalTarget(str(payload["target"])),
        reason=str(payload["reason"]),
        severity=str(payload["severity"]),
        summary=None if payload.get("summary") is None else str(payload.get("summary")),
        error=None if payload.get("error") is None else str(payload.get("error")),
        recommendation_code=None
        if payload.get("recommendation_code") is None
        else str(payload.get("recommendation_code")),
    )



def _serialize_escalation(escalation: SentinelEscalationArtifact) -> dict[str, object]:
    return {
        "escalation_id": escalation.escalation_id,
        "source_signal_reason": escalation.source_signal_reason,
        "severity": escalation.severity,
        "status": escalation.status.value,
        "created_at": escalation.created_at.isoformat(),
        "summary": escalation.summary,
        "approval_id": escalation.approval_id,
    }



def _deserialize_escalation(payload: dict[str, object]) -> SentinelEscalationArtifact:
    return SentinelEscalationArtifact(
        escalation_id=str(payload["escalation_id"]),
        source_signal_reason=str(payload["source_signal_reason"]),
        severity=str(payload["severity"]),
        status=EscalationStatus(str(payload["status"])),
        created_at=_parse_dt(str(payload["created_at"])),
        summary=str(payload["summary"]),
        approval_id=payload.get("approval_id"),
    )



def _serialize_approval(approval: ApprovalRequest) -> dict[str, object]:
    return {
        "approval_id": approval.approval_id,
        "requested_by": approval.requested_by,
        "action": approval.action,
        "resource": approval.resource,
        "status": approval.status.value,
        "created_at": approval.created_at.isoformat(),
        "request_kind": approval.request_kind,
        "context": approval.context,
        "decided_by": approval.decided_by,
        "decided_at": _dt(approval.decided_at),
        "decision_reason": approval.decision_reason,
    }


def _deserialize_approval(payload: dict[str, object]) -> ApprovalRequest:
    return ApprovalRequest(
        approval_id=str(payload["approval_id"]),
        requested_by=str(payload["requested_by"]),
        action=str(payload["action"]),
        resource=str(payload["resource"]),
        status=ApprovalStatus(str(payload["status"])),
        created_at=_parse_dt(str(payload["created_at"])),
        request_kind=str(payload.get("request_kind", "capability_grant")),
        context=dict(payload["context"]) if isinstance(payload.get("context"), dict) else None,
        decided_by=payload.get("decided_by"),
        decided_at=_parse_dt(payload.get("decided_at")),
        decision_reason=payload.get("decision_reason"),
    )


def _serialize_permission_grant(grant: PermissionGrant) -> dict[str, object]:
    return {
        "grant_id": grant.grant_id,
        "approval_id": grant.approval_id,
        "principal_id": grant.principal_id,
        "permission": grant.permission,
        "granted_by": grant.granted_by,
        "granted_at": grant.granted_at.isoformat(),
        "expires_at": _dt(grant.expires_at),
        "revoked_by": grant.revoked_by,
        "revoked_at": _dt(grant.revoked_at),
        "revoked_reason": grant.revoked_reason,
    }


def _deserialize_permission_grant(payload: dict[str, object]) -> PermissionGrant:
    return PermissionGrant(
        grant_id=str(payload["grant_id"]),
        approval_id=str(payload["approval_id"]),
        principal_id=str(payload["principal_id"]),
        permission=str(payload["permission"]),
        granted_by=str(payload["granted_by"]),
        granted_at=_parse_dt(str(payload["granted_at"])),
        expires_at=_parse_dt(payload.get("expires_at")),
        revoked_by=payload.get("revoked_by"),
        revoked_at=_parse_dt(payload.get("revoked_at")),
        revoked_reason=payload.get("revoked_reason"),
    )


def _serialize_boundary_permit(permit: BoundaryPermit) -> dict[str, object]:
    return {
        "permit_id": permit.permit_id,
        "approval_id": permit.approval_id,
        "principal_id": permit.principal_id,
        "boundary_kind": permit.boundary_kind.value,
        "selector": permit.selector,
        "granted_by": permit.granted_by,
        "granted_at": permit.granted_at.isoformat(),
        "uses_remaining": permit.uses_remaining,
        "expires_at": _dt(permit.expires_at),
        "revoked_by": permit.revoked_by,
        "revoked_at": _dt(permit.revoked_at),
        "revoked_reason": permit.revoked_reason,
    }


def _deserialize_boundary_permit(payload: dict[str, object]) -> BoundaryPermit:
    return BoundaryPermit(
        permit_id=str(payload["permit_id"]),
        approval_id=str(payload["approval_id"]),
        principal_id=str(payload["principal_id"]),
        boundary_kind=BoundaryKind(str(payload["boundary_kind"])),
        selector=str(payload["selector"]),
        granted_by=str(payload["granted_by"]),
        granted_at=_parse_dt(str(payload["granted_at"])),
        uses_remaining=int(payload.get("uses_remaining", 1)),
        expires_at=_parse_dt(payload.get("expires_at")),
        revoked_by=payload.get("revoked_by"),
        revoked_at=_parse_dt(payload.get("revoked_at")),
        revoked_reason=payload.get("revoked_reason"),
    )


def _serialize_boundary_policy_rule(rule: BoundaryPolicyRule) -> dict[str, object]:
    return {
        "rule_id": rule.rule_id,
        "principal_id": rule.principal_id,
        "kind": rule.kind.value,
        "mode": rule.mode.value,
        "selector": rule.selector,
        "created_by": rule.created_by,
        "created_at": rule.created_at.isoformat(),
        "priority": rule.priority,
        "reason": rule.reason,
        "expires_at": _dt(rule.expires_at),
        "revoked_at": _dt(rule.revoked_at),
        "operation": rule.operation,
    }


def _deserialize_boundary_policy_rule(payload: dict[str, object]) -> BoundaryPolicyRule:
    return BoundaryPolicyRule(
        rule_id=str(payload["rule_id"]),
        principal_id=str(payload["principal_id"]),
        kind=BoundaryKind(str(payload["kind"])),
        mode=PolicyMode(str(payload["mode"])),
        selector=str(payload["selector"]),
        created_by=str(payload["created_by"]),
        created_at=_parse_dt(str(payload["created_at"])),
        priority=int(payload.get("priority", 0)),
        reason=payload.get("reason"),
        expires_at=_parse_dt(payload.get("expires_at")),
        revoked_at=_parse_dt(payload.get("revoked_at")),
        operation=payload.get("operation"),
    )


def _serialize_mini_agent_run(run: MiniAgentRun) -> dict[str, object]:
    payload: dict[str, object] = {
        "run_id": run.run_id,
        "capsule_id": run.capsule_id,
        "mini_agent_type": run.mini_agent_type,
        "status": run.status.value,
        "created_at": run.created_at.isoformat(),
        "result_summary": run.result_summary,
    }
    metadata = dict(getattr(run, "metadata", {}) or {})
    if metadata:
        payload["metadata"] = metadata
    return payload



def _deserialize_mini_agent_run(payload: dict[str, object]) -> MiniAgentRun:
    return MiniAgentRun(
        run_id=str(payload["run_id"]),
        capsule_id=str(payload["capsule_id"]),
        mini_agent_type=str(payload["mini_agent_type"]),
        status=MiniAgentRunStatus(str(payload["status"])),
        created_at=_parse_dt(str(payload["created_at"])),
        result_summary=payload.get("result_summary"),
        metadata=dict(payload.get("metadata") or {}),
    )



def _serialize_mission_step(step: MissionStep) -> dict[str, object]:
    return {
        "step_id": step.step_id,
        "title": step.title,
        "status": step.status,
        "kind": step.kind,
        "capsule_id": step.capsule_id,
        "mini_agent_run_id": step.mini_agent_run_id,
        "mini_agent_run_ids": list(step.mini_agent_run_ids),
        "required_mini_agent_run_ids": list(step.required_mini_agent_run_ids),
        "notes": step.notes,
        "metadata": step.metadata,
    }



def _normalize_mission_step_metadata(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        return {}
    normalized: dict[str, object] = {}
    for key, item in value.items():
        if not isinstance(key, str):
            continue
        normalized[key] = item
    return normalized



def _deserialize_mission_step(payload: dict[str, object]) -> MissionStep:
    return MissionStep(
        step_id=str(payload["step_id"]),
        title=str(payload["title"]),
        status=str(payload["status"]),
        kind=str(payload["kind"]),
        capsule_id=payload.get("capsule_id"),
        mini_agent_run_id=payload.get("mini_agent_run_id"),
        mini_agent_run_ids=tuple(str(run_id) for run_id in payload.get("mini_agent_run_ids", [])),
        required_mini_agent_run_ids=tuple(
            str(run_id) for run_id in payload.get("required_mini_agent_run_ids", [])
        ),
        notes=payload.get("notes"),
        metadata=_normalize_mission_step_metadata(payload.get("metadata")),
    )



def _serialize_mission_checklist_item(item: MissionChecklistItem) -> dict[str, object]:
    return {
        "item_id": item.item_id,
        "label": item.label,
        "required": item.required,
        "satisfied": item.satisfied,
        "details": item.details,
    }



def _deserialize_mission_checklist_item(payload: dict[str, object]) -> MissionChecklistItem:
    return MissionChecklistItem(
        item_id=str(payload["item_id"]),
        label=str(payload["label"]),
        required=bool(payload.get("required", True)),
        satisfied=bool(payload.get("satisfied", False)),
        details=payload.get("details"),
    )



def _serialize_mission(mission: MissionRecord) -> dict[str, object]:
    return {
        "mission_id": mission.mission_id,
        "owner": mission.owner,
        "title": mission.title,
        "goal": mission.goal,
        "status": mission.status.value,
        "continuation_policy": mission.continuation_policy.value,
        "created_from_capsule_id": mission.created_from_capsule_id,
        "active_capsule_id": mission.active_capsule_id,
        "active_step_id": mission.active_step_id,
        "steps": [_serialize_mission_step(step) for step in mission.steps],
        "completion_checklist": [
            _serialize_mission_checklist_item(item) for item in mission.completion_checklist
        ],
        "blocked_reason": mission.blocked_reason,
        "waiting_on": mission.waiting_on,
        "result_summary": mission.result_summary,
        "terminal_reason": None if mission.terminal_reason is None else mission.terminal_reason.value,
        "last_progress_message": mission.last_progress_message,
        "created_at": _dt(mission.created_at),
        "updated_at": _dt(mission.updated_at),
    }



def _deserialize_mission(payload: dict[str, object]) -> MissionRecord:
    terminal_reason = payload.get("terminal_reason")
    return MissionRecord(
        mission_id=str(payload["mission_id"]),
        owner=str(payload["owner"]),
        title=str(payload["title"]),
        goal=str(payload["goal"]),
        status=MissionStatus(str(payload["status"])),
        continuation_policy=MissionContinuationPolicy(str(payload["continuation_policy"])),
        created_from_capsule_id=payload.get("created_from_capsule_id"),
        active_capsule_id=payload.get("active_capsule_id"),
        active_step_id=payload.get("active_step_id"),
        steps=tuple(_deserialize_mission_step(dict(step)) for step in payload.get("steps", [])),
        completion_checklist=tuple(
            _deserialize_mission_checklist_item(dict(item))
            for item in payload.get("completion_checklist", [])
        ),
        blocked_reason=payload.get("blocked_reason"),
        waiting_on=payload.get("waiting_on"),
        result_summary=payload.get("result_summary"),
        terminal_reason=None if terminal_reason is None else MissionTerminalReason(str(terminal_reason)),
        last_progress_message=payload.get("last_progress_message"),
        created_at=_parse_dt(payload.get("created_at")),
        updated_at=_parse_dt(payload.get("updated_at")),
    )



def _deserialize_browser_skill_source(value: object) -> BrowserSkillSource | None:
    if not (isinstance(value, dict) and isinstance(value.get("owner"), str) and isinstance(value.get("start_url"), str)):
        return None
    return BrowserSkillSource(
        owner=value["owner"],
        start_url=value["start_url"],
        result_path=str(value.get("result_path") or ""),
        # Only the known fields, so a record of a newer version still loads.
        steps=tuple(SiteStep(*(str(step.get(name) or "") for name in ("kind", "name", "method", "leads_to")))
                    for step in value.get("steps") or () if isinstance(step, dict)),
        obstacles=tuple(value.get("obstacles") or ()),
        last_worked_at=_parse_dt(value.get("last_worked_at")),
        last_failed_at=_parse_dt(value.get("last_failed_at")),
        failures=int(value.get("failures") or 0),
    )


def _serialize_browser_skill_source(source: BrowserSkillSource) -> dict[str, object]:
    return {**asdict(source), "steps": [asdict(step) for step in source.steps], "obstacles": list(source.obstacles),
            "last_worked_at": _dt(source.last_worked_at), "last_failed_at": _dt(source.last_failed_at)}


def _serialize_builder_proposal(proposal: BuilderProposal) -> dict[str, object]:
    return {
        **({"browser_source": _serialize_browser_skill_source(proposal.browser_source)}
           if proposal.browser_source else {}),
        "decision_type": proposal.decision_type.value,
        "title": proposal.title,
        "summary": proposal.summary,
        "confidence": proposal.confidence,
        "approval_mode": proposal.approval_mode,
        "suggested_skill_title": proposal.suggested_skill_title,
        "suggested_trigger": proposal.suggested_trigger,
        "suggested_steps": list(proposal.suggested_steps),
        "suggested_tags": list(proposal.suggested_tags),
        "dependency_id": proposal.dependency_id,
        "dependency_package": proposal.dependency_package,
        "dependency_import_name": proposal.dependency_import_name,
        "dependency_requirement": proposal.dependency_requirement,
        "dependency_install_command": list(proposal.dependency_install_command),
        "dependency_docs_url": proposal.dependency_docs_url,
        "dependency_github_url": proposal.dependency_github_url,
        "dependency_license": proposal.dependency_license,
        "dependency_usage_note": proposal.dependency_usage_note,
    }



def _deserialize_builder_proposal(payload: dict[str, object]) -> BuilderProposal:
    return BuilderProposal(
        browser_source=_deserialize_browser_skill_source(payload.get("browser_source")),
        decision_type=BuilderDecisionType(str(payload["decision_type"])),
        title=str(payload["title"]),
        summary=str(payload["summary"]),
        confidence=float(payload["confidence"]),
        approval_mode=str(payload["approval_mode"]),
        suggested_skill_title=payload.get("suggested_skill_title"),
        suggested_trigger=payload.get("suggested_trigger"),
        suggested_steps=tuple(payload.get("suggested_steps", [])),
        suggested_tags=tuple(payload.get("suggested_tags", [])),
        dependency_id=payload.get("dependency_id"),
        dependency_package=payload.get("dependency_package"),
        dependency_import_name=payload.get("dependency_import_name"),
        dependency_requirement=payload.get("dependency_requirement"),
        dependency_install_command=tuple(payload.get("dependency_install_command", [])),
        dependency_docs_url=payload.get("dependency_docs_url"),
        dependency_github_url=payload.get("dependency_github_url"),
        dependency_license=payload.get("dependency_license"),
        dependency_usage_note=payload.get("dependency_usage_note"),
    )



def _serialize_builder_proposal_record(record: BuilderProposalRecord) -> dict[str, object]:
    return {
        "proposal_id": record.proposal_id,
        "proposal": _serialize_builder_proposal(record.proposal),
        "status": record.status,
        "created_at": _dt(record.created_at),
        "accepted_skill_id": record.accepted_skill_id,
        "resolved_at": _dt(record.resolved_at),
        "context_key": record.context_key,
        "result": record.result,
    }



def _deserialize_builder_proposal_record(payload: dict[str, object]) -> BuilderProposalRecord:
    raw_created_at = payload.get("created_at")
    if raw_created_at is None:
        raw_created_at = payload.get("resolved_at")
    created_at = _parse_dt(raw_created_at)
    if created_at is None:
        created_at = _BUILDER_PROPOSAL_FALLBACK_CREATED_AT
    return BuilderProposalRecord(
        proposal_id=str(payload["proposal_id"]),
        proposal=_deserialize_builder_proposal(dict(payload["proposal"])),
        status=str(payload["status"]),
        created_at=created_at,
        accepted_skill_id=payload.get("accepted_skill_id"),
        resolved_at=_parse_dt(payload.get("resolved_at")),
        context_key=payload.get("context_key"),
        result=payload.get("result"),
    )



def _serialize_skill_revision(revision: SkillRevision) -> dict[str, object]:
    return {
        "revision": revision.revision,
        "title": revision.title,
        "summary": revision.summary,
        "trigger": revision.trigger,
        "steps": list(revision.steps),
        "tags": list(revision.tags),
        "updated_at": _dt(revision.updated_at),
    }


def _deserialize_skill_revision(payload: dict[str, object]) -> SkillRevision:
    return SkillRevision(
        revision=int(payload.get("revision", 1)),
        title=str(payload["title"]),
        summary=str(payload["summary"]),
        trigger=str(payload["trigger"]),
        steps=list(payload.get("steps", [])),
        tags=list(payload.get("tags", [])),
        updated_at=_parse_dt(payload.get("updated_at")),
    )


def _serialize_skill_workflow_signal(signal: SkillWorkflowSignal) -> dict[str, object]:
    return {
        "source": signal.source,
        "summary": signal.summary,
        "recorded_at": _dt(signal.recorded_at),
    }


def _deserialize_skill_workflow_signal(payload: dict[str, object]) -> SkillWorkflowSignal:
    return SkillWorkflowSignal(
        source=str(payload["source"]),
        summary=str(payload["summary"]),
        recorded_at=_parse_dt(payload.get("recorded_at")),
    )


def _serialize_skill(skill: SkillRecord) -> dict[str, object]:
    return {
        **({"browser_source": _serialize_browser_skill_source(skill.browser_source)}
           if skill.browser_source else {}),
        "skill_id": skill.skill_id,
        "title": skill.title,
        "summary": skill.summary,
        "trigger": skill.trigger,
        "steps": list(skill.steps),
        "tags": list(skill.tags),
        "created_at": _dt(skill.created_at),
        "updated_at": _dt(skill.updated_at),
        "revision": skill.revision,
        "revision_history": [_serialize_skill_revision(revision) for revision in skill.revision_history],
        "workflow_signals": [_serialize_skill_workflow_signal(signal) for signal in skill.workflow_signals],
    }



def _deserialize_skill(payload: dict[str, object]) -> SkillRecord:
    return SkillRecord(
        browser_source=_deserialize_browser_skill_source(payload.get("browser_source")),
        skill_id=str(payload["skill_id"]),
        title=str(payload["title"]),
        summary=str(payload["summary"]),
        trigger=str(payload["trigger"]),
        steps=list(payload.get("steps", [])),
        tags=list(payload.get("tags", [])),
        created_at=_parse_dt(payload.get("created_at")),
        updated_at=_parse_dt(payload.get("updated_at")),
        revision=int(payload.get("revision", 1)),
        revision_history=[
            _deserialize_skill_revision(dict(revision_payload))
            for revision_payload in payload.get("revision_history", [])
        ],
        workflow_signals=[
            _deserialize_skill_workflow_signal(dict(signal_payload))
            for signal_payload in payload.get("workflow_signals", [])
        ],
    )



def _serialize_user_memory_entry(entry: UserMemoryEntry) -> dict[str, object]:
    return {
        "entry_id": entry.entry_id,
        "owner": entry.owner,
        "kind": entry.kind.value,
        "key": entry.key,
        "value": entry.value,
        "source": entry.source,
        "created_at": _dt(entry.created_at),
        "updated_at": _dt(entry.updated_at),
        "use_count": int(getattr(entry, "use_count", 0) or 0),
        "use_score": float(getattr(entry, "use_score", 0.0) or 0.0),
        "last_used_at": _dt(getattr(entry, "last_used_at", None)),
        "expires_at": _dt(entry.expires_at),
        "calendar_provider": entry.calendar_provider,
        "calendar_binding": entry.calendar_binding,
        "calendar_start": _dt(entry.calendar_start),
        "calendar_end": _dt(entry.calendar_end),
        **({"search_words": entry.search_words} if entry.search_words else {}),
        **({"replaced_value": entry.replaced_value} if entry.replaced_value else {}),
    }



def _deserialize_user_memory_entry(payload: dict[str, object]) -> UserMemoryEntry:
    return UserMemoryEntry(
        entry_id=str(payload["entry_id"]),
        owner=str(payload["owner"]),
        kind=UserMemoryKind(str(payload["kind"])),
        key=str(payload["key"]),
        value=str(payload["value"]),
        source=payload.get("source"),
        created_at=_parse_dt(payload.get("created_at")),
        updated_at=_parse_dt(payload.get("updated_at")),
        use_count=int(payload.get("use_count") or 0),
        use_score=float(payload.get("use_score") or 0.0),
        last_used_at=_parse_dt(payload.get("last_used_at")),
        expires_at=_parse_dt(payload.get("expires_at")),
        calendar_provider=payload.get("calendar_provider"),
        calendar_binding=payload.get("calendar_binding"),
        calendar_start=_parse_dt(payload.get("calendar_start")),
        calendar_end=_parse_dt(payload.get("calendar_end")),
        search_words=str(payload.get("search_words") or ""),
        replaced_value=str(payload.get("replaced_value") or ""),
    )


_MEMORY_READ_CACHE: dict[str, tuple[tuple, tuple[UserMemoryEntry, ...]]] = {}
_MEMORY_READ_CACHE_LOCK = threading.RLock()


def read_persisted_memory_entries(path: str | Path) -> list[UserMemoryEntry] | None:
    """Read only encrypted memory rows, with cheap snapshot invalidation.

    Chat must never reload the full runtime/history database to refresh memory.
    None means this is not a persisted SQLite memory store.
    """
    from dataclasses import replace

    target = Path(path).expanduser().resolve()
    if not target.is_file() or not _is_sqlite_runtime_path(target):
        return None
    collections = tuple(sorted(_ENCRYPTED_SQLITE_COLLECTIONS))
    with sqlite_connection(target.as_uri() + "?mode=ro", uri=True, timeout=0.2) as conn:
        conn.execute("BEGIN")
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('memory','runtime_meta')")}
        if "memory" not in tables:
            # Chat/history auxiliary tables can predate the first full checkpoint.
            return []
        fingerprint = tuple(conn.execute(
            "SELECT collection, count(*), max(updated_at) FROM memory GROUP BY collection"
        ).fetchall())
        revision = conn.execute("SELECT value FROM runtime_meta WHERE key='memory_revision'").fetchone() if "runtime_meta" in tables else None
        fingerprint = (target.stat().st_ino, revision, fingerprint)
        with _MEMORY_READ_CACHE_LOCK:
            cached = _MEMORY_READ_CACHE.get(str(target))
            if cached is not None and cached[0] == fingerprint:
                return [replace(entry) for entry in cached[1]]
        entries = []
        memory_cipher = None
        for collection, payload in conn.execute("SELECT collection, payload FROM memory"):
            if collection not in collections:
                continue
            try:
                # One consistent encrypted snapshot uses one verified key.
                # Keep this local to the read: later revisions/key rotations
                # still resolve the current key and verify every row.
                if memory_cipher is None and payload.startswith(_ENCRYPTED_RUNTIME_MEMORY_PREFIX):
                    memory_cipher = _runtime_memory_cipher_for(target)
                entries.append(_deserialize_user_memory_entry(
                    _decode_sqlite_runtime_payload(collection, target, payload, memory_cipher)))
            except (ValueError, KeyError, TypeError, InvalidToken) as exc:
                raise ValueError("Persisted memory could not be verified") from exc
        with _MEMORY_READ_CACHE_LOCK:
            if len(_MEMORY_READ_CACHE) >= 16:
                _MEMORY_READ_CACHE.pop(next(iter(_MEMORY_READ_CACHE)))
            _MEMORY_READ_CACHE[str(target)] = (fingerprint, tuple(entries))
        return [replace(entry) for entry in entries]


def _mark_memory_snapshot_persisted(store: RuntimeStore, payload: dict[str, object]) -> None:
    written = {str(entry["entry_id"]): entry for collection in _ENCRYPTED_SQLITE_COLLECTIONS
               for entry in payload.get(collection, []) if isinstance(entry, dict)}
    for identity in tuple(store._dirty_memory_entry_ids):
        current = store.get_user_memory_entry(identity)
        if (None if current is None else _serialize_user_memory_entry(current)) == written.get(identity):
            store._dirty_memory_entry_ids.discard(identity)
            store._memory_reinforcement_only_ids.discard(identity)


def save_user_memory_entry(entry: UserMemoryEntry, path: str | Path, obsolete: tuple[UserMemoryEntry, ...] = ()) -> Path:
    """Commit one encrypted memory entry without rewriting runtime/history data.

    Obsolete copies of the same fact are removed in the same transaction.
    """
    return save_user_memory_entries([entry], path, obsolete=obsolete)


def save_user_memory_entries(
    entries: list[UserMemoryEntry], path: str | Path, *, preserve_newer: bool = False,
    obsolete: tuple[UserMemoryEntry, ...] = (),
) -> Path:
    """Commit a scoped set of encrypted memory entries in one transaction."""
    target = Path(path).expanduser().resolve()
    if not _is_sqlite_runtime_path(target):
        raise ValueError("Scoped memory writes require a SQLite runtime store")
    changes: dict[str, UserMemoryEntry | None] = {entry.entry_id: None for entry in obsolete}
    changes.update((entry.entry_id, entry) for entry in entries)
    _commit_memory_changes(target, changes, preserve_newer=preserve_newer,
                           owners={entry.entry_id: entry.owner for entry in (*obsolete, *entries)})
    return target


def _commit_memory_changes(target, changes, *, expected=None, preserve_newer=False, ordered=False, atomic=False, owners=None):
    """Apply a batch of encrypted changes. A stale Builder cannot undo an intervening edit or deletion."""
    if not changes:
        return {}
    collection_by_kind = {
        UserMemoryKind.FACT: "user_facts",
        UserMemoryKind.PREFERENCE: "preferences",
        UserMemoryKind.ENVIRONMENT_FACT: "environment_facts",
    }
    from nullion.memory import GUESSED_SOURCES, STATED_SOURCE

    committed = {}
    with _scoped_runtime_write(target) as (conn, _):
        cipher = _runtime_memory_cipher_for(target)
        matching_rows = {}
        for collection, key, raw in conn.execute("SELECT collection,item_key,payload FROM memory"):
            data = _decode_sqlite_runtime_payload(collection, target, raw, cipher)
            identity = data.get("entry_id")
            if identity in changes:
                matching_rows.setdefault(identity, []).append((collection, key, _deserialize_user_memory_entry(data)))
        changed = False
        for identity, entry in changes.items():
            rows = matching_rows.get(identity, ())
            before = expected.get(identity) if expected is not None else None
            old = rows[-1][2] if rows else None
            owner = entry.owner if entry else before.owner if before else (owners or {}).get(identity)
            if any(saved.owner != owner for _, _, saved in rows):
                raise ValueError("Memory identity belongs to another owner")
            # Corrections to the same Builder entry follow turn admission
            # order. Manual writes, deletions and owner changes always win.
            # The user's own words may also correct an earlier guess, never the reverse.
            correction = (ordered and old and entry
                          and (old.source == entry.source or entry.source == STATED_SOURCE)
                          and old.source in GUESSED_SOURCES | {STATED_SOURCE}
                          and old.updated_at and entry.updated_at and old.updated_at < entry.updated_at)
            precedence = (ordered and old and entry and (
                old.kind is UserMemoryKind.PREFERENCE and entry.kind is not UserMemoryKind.PREFERENCE
                or old.source == "explicit_memory_tool" and old.kind is UserMemoryKind.PREFERENCE))
            if ((expected is not None and old != before and not correction) or precedence or (
                    (ordered or preserve_newer) and entry and entry.updated_at and old
                    and old.updated_at and old.updated_at > entry.updated_at)):
                if atomic:
                    raise ValueError("Memory changed during compaction")
                committed[identity] = old
                continue
            committed[identity] = entry
            if entry == old and len(rows) <= 1:
                continue
            for collection, key, _ in rows:
                conn.execute("DELETE FROM memory WHERE collection=? AND item_key=?", (collection, key))
            if entry is not None:
                collection = collection_by_kind[entry.kind]
                encoded = _encode_sqlite_runtime_payload(collection, target, _serialize_user_memory_entry(entry), cipher)
                conn.execute("INSERT INTO memory (collection,item_key,payload,updated_at) VALUES (?,?,?,?)",
                             (collection, _new_encrypted_memory_key(), encoded, datetime.now(UTC).isoformat()))
            changed = True
        if changed:
            conn.execute("INSERT OR REPLACE INTO runtime_meta (key,value) VALUES (?,?)", ("memory_revision", uuid4().hex))
    return committed


def commit_builder_memory(store: RuntimeStore, target: Path, existing, staged: RuntimeStore, *,
                          ordered=False, atomic=False):
    """Persist only changes to the entries provided to this memory run."""
    before = {row.entry_id: row for row in existing}
    changes = {key: staged.get_user_memory_entry(key) for key in staged._dirty_memory_entry_ids}
    pending = store._dirty_memory_entry_ids - store._memory_reinforcement_only_ids
    if atomic and pending.intersection(changes):
        raise ValueError("Memory edits pending during compaction")
    changes = {key: row for key, row in changes.items() if before.get(key) != row and key not in pending}
    if not changes:
        return 0, 0
    local = {key: store.get_user_memory_entry(key) for key in changes}
    committed = _commit_memory_changes(target.resolve(), changes, expected=before, ordered=ordered, atomic=atomic)
    for key, row in committed.items():
        # An explicit local edit can arrive during the model call or commit.
        if (store.get_user_memory_entry(key) is not local[key] or
                key in store._dirty_memory_entry_ids and key not in store._memory_reinforcement_only_ids):
            continue
        if key in store._memory_reinforcement_only_ids:
            store._memory_reinforcement_only_ids.discard(key)
            store._dirty_memory_entry_ids.discard(key)
        store._drop_user_memory_entry(key)
        if row is not None:
            store._user_memory_collection_for_kind(row.kind)[key] = row
    applied = {key for key, value in changes.items() if committed[key] == value}
    removed = sum(changes[key] is None for key in applied)
    return len(applied) - removed, removed


def _serialize_skill_execution_plan(capsule_id: str, plan: SkillExecutionPlan) -> dict[str, object]:
    return {
        "capsule_id": capsule_id,
        "plan_id": plan.plan_id,
        "skill_id": plan.skill_id,
        "title": plan.title,
        "steps": list(plan.steps),
        "safety_mode": plan.safety_mode,
        "step_states": list(plan.step_states),
        "active_step_index": plan.active_step_index,
    }



def _deserialize_skill_execution_plan(payload: dict[str, object]) -> tuple[str, SkillExecutionPlan]:
    capsule_id = str(payload["capsule_id"])
    plan = SkillExecutionPlan(
        plan_id=str(payload["plan_id"]),
        skill_id=str(payload["skill_id"]),
        title=str(payload["title"]),
        steps=tuple(str(step) for step in payload.get("steps", [])),
        safety_mode=str(payload.get("safety_mode", "suggest_only")),
        step_states=tuple(str(state) for state in payload.get("step_states", [])),
        active_step_index=payload.get("active_step_index"),
    )
    return capsule_id, plan


def _serialize_enum_like(value: object) -> object:
    return getattr(value, "value", value)


def _serialize_task_frame_target(target: TaskFrameTarget | None) -> dict[str, object] | None:
    if target is None:
        return None
    return {
        "kind": target.kind,
        "value": target.value,
        "normalized_value": target.normalized_value,
    }


def _deserialize_task_frame_target(payload: dict[str, object] | None) -> TaskFrameTarget | None:
    if payload is None:
        return None
    return TaskFrameTarget(
        kind=str(payload["kind"]),
        value=str(payload["value"]),
        normalized_value=payload.get("normalized_value"),
    )


def _serialize_task_frame(frame: TaskFrame) -> dict[str, object]:
    return {
        "frame_id": frame.frame_id,
        "conversation_id": frame.conversation_id,
        "branch_id": frame.branch_id,
        "source_turn_id": frame.source_turn_id,
        "parent_frame_id": frame.parent_frame_id,
        "status": frame.status.value,
        "operation": frame.operation.value,
        "target": _serialize_task_frame_target(frame.target),
        "execution": {
            "preferred_tool_family": frame.execution.preferred_tool_family,
            "fallback_tool_family": frame.execution.fallback_tool_family,
            "approval_sensitive": frame.execution.approval_sensitive,
            "boundary_kind": frame.execution.boundary_kind,
        },
        "output": {
            "artifact_kind": frame.output.artifact_kind,
            "delivery_mode": frame.output.delivery_mode,
            "response_shape": frame.output.response_shape,
        },
        "finish": {
            "requires_attempt": frame.finish.requires_attempt,
            "requires_artifact_delivery": frame.finish.requires_artifact_delivery,
            "required_artifact_kind": frame.finish.required_artifact_kind,
            "required_tool_completion": list(frame.finish.required_tool_completion),
        },
        "summary": frame.summary,
        "created_at": frame.created_at.isoformat(),
        "updated_at": frame.updated_at.isoformat(),
        "last_activity_turn_id": frame.last_activity_turn_id,
        "completion_turn_id": frame.completion_turn_id,
        "metadata": dict(frame.metadata),
    }


def _deserialize_task_frame(payload: dict[str, object]) -> TaskFrame:
    execution_payload = dict(payload.get("execution") or {})
    output_payload = dict(payload.get("output") or {})
    finish_payload = dict(payload.get("finish") or {})
    raw_target = payload.get("target")
    target_payload = dict(raw_target) if isinstance(raw_target, dict) else None
    return TaskFrame(
        frame_id=str(payload["frame_id"]),
        conversation_id=str(payload["conversation_id"]),
        branch_id=str(payload["branch_id"]),
        source_turn_id=str(payload["source_turn_id"]),
        parent_frame_id=payload.get("parent_frame_id"),
        status=TaskFrameStatus(str(payload["status"])),
        operation=TaskFrameOperation(str(payload["operation"])),
        target=_deserialize_task_frame_target(target_payload),
        execution=TaskFrameExecutionContract(
            preferred_tool_family=execution_payload.get("preferred_tool_family"),
            fallback_tool_family=execution_payload.get("fallback_tool_family"),
            approval_sensitive=bool(execution_payload.get("approval_sensitive", False)),
            boundary_kind=execution_payload.get("boundary_kind"),
        ),
        output=TaskFrameOutputContract(
            artifact_kind=output_payload.get("artifact_kind"),
            delivery_mode=output_payload.get("delivery_mode"),
            response_shape=output_payload.get("response_shape"),
        ),
        finish=TaskFrameFinishCriteria(
            requires_attempt=bool(finish_payload.get("requires_attempt", True)),
            requires_artifact_delivery=bool(finish_payload.get("requires_artifact_delivery", False)),
            required_artifact_kind=finish_payload.get("required_artifact_kind"),
            required_tool_completion=tuple(str(name) for name in finish_payload.get("required_tool_completion", [])),
        ),
        summary=str(payload["summary"]),
        created_at=_parse_dt(str(payload["created_at"])),
        updated_at=_parse_dt(str(payload["updated_at"])),
        last_activity_turn_id=payload.get("last_activity_turn_id"),
        completion_turn_id=payload.get("completion_turn_id"),
        metadata=dict(payload.get("metadata") or {}),
    )


def _serialize_active_task_frame(conversation_id: str, frame_id: str) -> dict[str, object]:
    return {
        "conversation_id": conversation_id,
        "frame_id": frame_id,
    }


def _deserialize_active_task_frame(payload: dict[str, object]) -> tuple[str, str]:
    return str(payload["conversation_id"]), str(payload["frame_id"])


def _serialize_conversation_turn(turn: ConversationTurn) -> dict[str, object]:
    return {
        "turn_id": turn.turn_id,
        "conversation_id": turn.conversation_id,
        "branch_id": turn.branch_id,
        "parent_turn_id": turn.parent_turn_id,
        "disposition": _serialize_enum_like(turn.disposition),
        "user_message": turn.user_message,
        "status": turn.status,
        "created_at": turn.created_at.isoformat(),
        "disposition_reason": turn.disposition_reason,
        "started_snapshot_summary": turn.started_snapshot_summary,
        "cancellation_token": turn.cancellation_token,
    }


def _deserialize_conversation_turn(payload: dict[str, object]) -> ConversationTurn:
    return ConversationTurn(
        turn_id=str(payload["turn_id"]),
        conversation_id=str(payload["conversation_id"]),
        branch_id=str(payload["branch_id"]),
        parent_turn_id=payload.get("parent_turn_id"),
        disposition=ConversationTurnDisposition(str(payload["disposition"])),
        user_message=str(payload["user_message"]),
        status=str(payload["status"]),
        created_at=_parse_dt(str(payload["created_at"])),
        disposition_reason=payload.get("disposition_reason"),
        started_snapshot_summary=payload.get("started_snapshot_summary"),
        cancellation_token=payload.get("cancellation_token"),
    )


def _serialize_conversation_branch(branch: ConversationBranch) -> dict[str, object]:
    return {
        "branch_id": branch.branch_id,
        "conversation_id": branch.conversation_id,
        "status": _serialize_enum_like(branch.status),
        "created_from_turn_id": branch.created_from_turn_id,
        "superseded_by_branch_id": branch.superseded_by_branch_id,
        "cancelled_at": _dt(branch.cancelled_at),
    }


def _deserialize_conversation_branch(payload: dict[str, object]) -> ConversationBranch:
    return ConversationBranch(
        branch_id=str(payload["branch_id"]),
        conversation_id=str(payload["conversation_id"]),
        status=ConversationBranchStatus(str(payload["status"])),
        created_from_turn_id=str(payload["created_from_turn_id"]),
        superseded_by_branch_id=payload.get("superseded_by_branch_id"),
        cancelled_at=_parse_dt(payload.get("cancelled_at")),
    )


def _serialize_conversation_head(conversation_id: str, head: dict[str, str | None]) -> dict[str, object]:
    return {
        "conversation_id": conversation_id,
        "active_branch_id": head.get("active_branch_id"),
        "active_turn_id": head.get("active_turn_id"),
    }


def _deserialize_conversation_head(payload: dict[str, object]) -> tuple[str, str | None, str | None]:
    return (
        str(payload["conversation_id"]),
        payload.get("active_branch_id"),
        payload.get("active_turn_id"),
    )


def _serialize_conversation_commit(conversation_id: str, idempotency_keys: set[str]) -> dict[str, object]:
    return {
        "conversation_id": conversation_id,
        "idempotency_keys": sorted(idempotency_keys),
    }


def _deserialize_conversation_commit(payload: dict[str, object]) -> tuple[str, list[str]]:
    conversation_id = str(payload["conversation_id"])
    keys = [str(key) for key in payload.get("idempotency_keys", [])]
    return conversation_id, keys


def _serialize_conversation_ingress_ids(conversation_id: str, ingress_ids: set[str]) -> dict[str, object]:
    return {
        "conversation_id": conversation_id,
        "ingress_ids": sorted(ingress_ids),
    }


def _deserialize_conversation_ingress_ids(payload: dict[str, object]) -> tuple[str, list[str]]:
    conversation_id = str(payload["conversation_id"])
    ingress_ids = [str(ingress_id) for ingress_id in payload.get("ingress_ids", [])]
    return conversation_id, ingress_ids



def _looks_like_sqlite_runtime_file(path: Path) -> bool:
    name = path.name.lower()
    return (
        path.suffix.lower() in RUNTIME_SQLITE_SUFFIXES
        or ".db." in name
        or ".sqlite." in name
        or ".sqlite3." in name
    )


def _sqlite_quick_check(path: Path) -> str | None:
    if not _looks_like_sqlite_runtime_file(path):
        return None
    try:
        with sqlite_connection(str(path), timeout=10) as conn:
            row = conn.execute("PRAGMA quick_check").fetchone()
    except sqlite3.Error as exc:
        return str(exc) or exc.__class__.__name__
    return str(row[0]) if row else "no result"


def _runtime_backup_record(
    checkpoint_path: Path,
    candidate: Path,
    *,
    restore_id: str,
    generation: int | None,
    kind: str,
) -> dict[str, object]:
    try:
        stat = candidate.stat()
        size_bytes = stat.st_size
        modified_at = stat.st_mtime
    except OSError:
        size_bytes = 0
        modified_at = None
    integrity = _sqlite_quick_check(candidate)
    return {
        "generation": generation,
        "restore_id": restore_id,
        "name": candidate.name,
        "path": str(candidate),
        "kind": kind,
        "size_bytes": size_bytes,
        "modified_at": modified_at,
        "integrity": integrity,
        "restorable": candidate.exists() and (integrity in {None, "ok"}),
        "checkpoint": checkpoint_path.name,
    }


def _restore_candidate_for_token(target: Path, token: int | str) -> Path:
    if isinstance(token, int):
        return _backup_path_for(target, token)
    normalized = str(token).strip()
    if not normalized:
        raise FileNotFoundError(target.with_name(f"{target.name}."))
    if normalized.isdigit():
        return _backup_path_for(target, int(normalized))
    allowed_prefixes = ("corrupt-", "pre-smart-restore-")
    if not normalized.startswith(allowed_prefixes):
        raise FileNotFoundError(target.with_name(f"{target.name}.{normalized}"))
    candidate = target.with_name(f"{target.name}.{normalized}")
    if candidate.name != f"{target.name}.{normalized}":
        raise FileNotFoundError(candidate)
    return candidate



def _sqlite_runtime_ddl() -> str:
    table_blocks = [
        f"""
CREATE TABLE IF NOT EXISTS {table_name} (
    collection TEXT NOT NULL,
    item_key   TEXT NOT NULL,
    payload    TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (collection, item_key)
);
CREATE INDEX IF NOT EXISTS idx_{table_name}_collection
    ON {table_name} (collection);
CREATE INDEX IF NOT EXISTS idx_{table_name}_item_key
    ON {table_name} (item_key);
CREATE INDEX IF NOT EXISTS idx_{table_name}_collection_updated
    ON {table_name} (collection, updated_at);
"""
        for table_name in _SQLITE_TABLE_NAMES
    ]
    runtime_event_indexes = """
CREATE INDEX IF NOT EXISTS idx_runtime_events_type_created
    ON runtime_events (
        json_extract(payload, '$.event_type'),
        json_extract(payload, '$.created_at')
    );
CREATE INDEX IF NOT EXISTS idx_runtime_events_conversation_created
    ON runtime_events (
        json_extract(payload, '$.payload.conversation_id'),
        json_extract(payload, '$.created_at')
    );
CREATE INDEX IF NOT EXISTS idx_runtime_events_tool_created
    ON runtime_events (
        json_extract(payload, '$.payload.tool_name'),
        json_extract(payload, '$.created_at')
    );
CREATE INDEX IF NOT EXISTS idx_conversation_events_conversation_created
    ON conversation_events (
        json_extract(payload, '$.conversation_id'),
        json_extract(payload, '$.created_at')
    );
CREATE INDEX IF NOT EXISTS idx_conversation_events_type_created
    ON conversation_events (
        json_extract(payload, '$.event_type'),
        json_extract(payload, '$.created_at')
    );
"""
    return """
CREATE TABLE IF NOT EXISTS runtime_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
""" + "\n".join(table_blocks) + runtime_event_indexes


def check_runtime_checkpoint_readiness(path: str | Path) -> None:
    """Rehearse the installed checkpoint's startup schema without committing changes."""
    source = Path(path).expanduser()
    if not source.exists():
        return
    if not _is_sqlite_runtime_path(source):
        load_runtime_store(source)
        return
    with sqlite_connection(source.absolute().as_uri() + "?mode=rw", timeout=10, uri=True) as conn:
        # Check the write lock without changing history or accepting a read-only fallback.
        conn.execute("BEGIN IMMEDIATE")
        objects = dict(conn.execute("SELECT name, type FROM sqlite_schema"))
        for name in ("runtime_meta", *_SQLITE_TABLE_NAMES):
            if name in objects and objects[name] != "table":
                raise ValueError(f"Runtime database object {name} must be a table")
        if "runtime_meta" in objects:
            row = conn.execute("SELECT value FROM runtime_meta WHERE key = 'format_version'").fetchone()
            if row is not None and int(row[0]) not in SUPPORTED_RUNTIME_STORE_FORMAT_VERSIONS:
                raise ValueError(f"Unsupported runtime store format version: {row[0]}")
        for table in _SQLITE_TABLE_NAMES:
            if table in objects:
                conn.execute(f"SELECT rowid, collection, item_key, payload, updated_at FROM {table} LIMIT 0")
                # Read one table row identifier without reading a history payload.
                conn.execute(f"SELECT rowid FROM {table} NOT INDEXED LIMIT 1").fetchone()
        # Rehearse startup schema changes in the same rollback transaction.
        # Existing indexes are no-ops. Building a missing expression index
        # checks the actual stored rows using SQLite's own JSON semantics.
        for statement in _sqlite_runtime_ddl().split(";"):
            if statement.strip():
                conn.execute(statement)
        conn.rollback()


def _valid_auxiliary_sqlite_row(collection: str, payload: str) -> bool:
    if collection != "cron_jobs":
        return True
    try:
        decoded = json.loads(payload)
    except Exception:
        return False
    return isinstance(decoded, dict) and bool(str(decoded.get("id") or "").strip())


def _read_sqlite_auxiliary_rows(source: Path) -> dict[str, list[tuple[str, str, str, str]]]:
    rows_by_table: dict[str, list[tuple[str, str, str, str]]] = {}
    source_uri = source.resolve().as_uri() + "?mode=ro&immutable=1"
    with sqlite_connection(source_uri, uri=True, timeout=10) as conn:
        for table_name, collections in _SQLITE_AUXILIARY_COLLECTIONS_BY_TABLE.items():
            if not _sqlite_table_exists(conn, table_name):
                continue
            table_rows: list[tuple[str, str, str, str]] = []
            for collection in collections:
                for row in conn.execute(
                    f"""SELECT collection, item_key, payload, updated_at
                        FROM {table_name}
                        WHERE collection = ?
                        ORDER BY rowid""",
                    (collection,),
                ):
                    row_collection = str(row[0] or "")
                    item_key = str(row[1] or "")
                    payload = str(row[2] or "")
                    updated_at = str(row[3] or "")
                    if not row_collection or not item_key or not payload or not updated_at:
                        continue
                    if not _valid_auxiliary_sqlite_row(row_collection, payload):
                        continue
                    table_rows.append((row_collection, item_key, payload, updated_at))
            if table_rows:
                rows_by_table[table_name] = table_rows
    return rows_by_table


def _auxiliary_row_count(rows_by_table: dict[str, list[tuple[str, str, str, str]]]) -> int:
    # The change log only grows. It must not make an old store look more complete.
    return sum(row[0] not in _CHANGE_COLLECTIONS for rows in rows_by_table.values() for row in rows)


def _auxiliary_latest_updated_at(rows_by_table: dict[str, list[tuple[str, str, str, str]]]) -> str:
    updated_values = [
        str(row[3] or "")
        for rows in rows_by_table.values()
        for row in rows
        if len(row) >= 4 and str(row[3] or "")
    ]
    return max(updated_values, default="")


def _runtime_auxiliary_backup_candidates(target: Path) -> list[Path]:
    candidates: list[Path] = []
    candidates.extend(target.parent.glob(f"{target.name}.bak*"))
    candidates.extend(target.parent.glob(f"{target.name}.before-*"))
    candidates.extend(target.parent.glob(f"{target.name}.pre-*"))
    candidates.extend(target.parent.glob(f"{target.name}.corrupt-*"))
    backups_dir = target.parent / "backups"
    if backups_dir.exists():
        candidates.extend(backups_dir.glob("**/runtime.db"))
    return sorted(
        (candidate for candidate in candidates if candidate.exists() and candidate.is_file()),
        key=lambda candidate: candidate.stat().st_mtime,
        reverse=True,
    )


def restore_sqlite_auxiliary_rows_from_candidates(
    sources: list[str | Path] | tuple[str | Path, ...],
    target: str | Path,
) -> int:
    """Restore auxiliary runtime rows from the best readable SQLite source."""

    target_path = Path(target)
    best_source: Path | None = None
    best_rows: dict[str, list[tuple[str, str, str, str]]] = {}
    best_score: tuple[int, str] = (0, "")
    seen: set[Path] = set()
    for raw_source in sources:
        source_path = Path(raw_source)
        if not source_path.exists() or not source_path.is_file():
            continue
        try:
            resolved = source_path.resolve()
        except OSError:
            resolved = source_path
        if resolved in seen:
            continue
        seen.add(resolved)
        try:
            rows_by_table = _read_sqlite_auxiliary_rows(source_path)
        except sqlite3.Error as exc:
            logger.warning("Could not read auxiliary runtime rows from %s: %s", source_path, exc)
            continue
        row_count = _auxiliary_row_count(rows_by_table)
        score = (row_count, _auxiliary_latest_updated_at(rows_by_table))
        if score > best_score:
            best_source = source_path
            best_rows = rows_by_table
            best_score = score
    restored = _auxiliary_row_count(best_rows)
    if best_source is None or restored <= 0:
        logger.warning("No auxiliary runtime rows could be restored into %s.", target_path)
        return 0
    target_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with sqlite_connection(str(target_path), timeout=10) as conn:
            conn.executescript(_sqlite_runtime_ddl())
            for table_name, rows in best_rows.items():
                collections = tuple(dict.fromkeys(row[0] for row in rows if row[0] not in _CHANGE_COLLECTIONS))
                conn.executemany(
                    f"DELETE FROM {table_name} WHERE collection = ?",
                    [(collection,) for collection in collections],
                )
                conn.executemany(
                    f"""INSERT OR REPLACE INTO {table_name}
                        (collection, item_key, payload, updated_at)
                        VALUES (?, ?, ?, ?)""",
                    rows,
                )
    except sqlite3.Error as exc:
        logger.warning(
            "Could not restore auxiliary runtime rows from %s into %s: %s",
            best_source,
            target_path,
            exc,
        )
        return 0
    logger.warning(
        "Restored %d auxiliary runtime row(s) from %s into %s.",
        restored,
        best_source,
        target_path,
    )
    return restored


def _restore_unloaded_history(sources: Iterable[Path], target: Path) -> int:
    """Bring back the history that was never in memory, after a damaged database was written anew.

    The damaged file comes first, as far as it can be read, and the newest readable backup adds what is missing.
    """
    restored = 0
    for source in dict.fromkeys(Path(source).resolve() for source in sources):
        complete = True
        try:
            with sqlite_connection(source.as_uri() + "?mode=ro&immutable=1", uri=True, timeout=10) as old, \
                    sqlite_connection(str(target), timeout=10) as conn:
                for collection in _SQLITE_HISTORY_COLLECTIONS:
                    table = _SQLITE_RUNTIME_TABLES[collection]
                    condition, values = loaded_rows(collection)
                    rows = old.execute(f"SELECT collection, item_key, payload, updated_at FROM {table} NOT INDEXED "
                                       "WHERE collection = ?", (collection,))
                    while True:
                        try:
                            row = rows.fetchone()
                        except sqlite3.DatabaseError:
                            complete = False
                            break
                        if row is None:
                            break
                        if conn.execute(f"SELECT 1 FROM (SELECT ? AS payload) WHERE json_valid(payload) AND NOT ({condition})",
                                        (row[2], *values)).fetchone():
                            restored += conn.execute(
                                f"INSERT OR IGNORE INTO {table} (collection, item_key, payload, updated_at) VALUES (?, ?, ?, ?)",
                                tuple(row)).rowcount
        except sqlite3.Error as exc:
            logger.warning("Could not read saved history from %s: %s", source, exc)
            continue
        if complete:
            break
    return restored


def restore_sqlite_auxiliary_rows(source: str | Path, target: str | Path) -> int:
    """Restore sidecar runtime rows that are not serialized in RuntimeStore."""

    target_path = Path(target)
    if not _is_sqlite_runtime_path(target_path):
        return 0
    return restore_sqlite_auxiliary_rows_from_candidates((source,), target_path)


def _log_runtime_sqlite_timing(
    operation: str,
    started_at: float,
    path: Path,
    *,
    records: int | None = None,
) -> None:
    if not RUNTIME_SQLITE_MEASURE_ENABLED:
        return
    elapsed_ms = (perf_counter() - started_at) * 1000
    extra = ""
    if records is not None:
        extra += " records=%s" % records
    try:
        size = path.stat().st_size
    except OSError:
        size = 0
    message = (
        "runtime SQLite %s took %.1fms path=%s size_bytes=%s%s"
        % (operation, elapsed_ms, path.name, size, extra)
    )
    if elapsed_ms >= RUNTIME_SQLITE_SLOW_MS:
        logger.warning(message)
    else:
        logger.debug(message)


def _sqlite_collection_item_key(collection: str, index: int, item: object) -> str:
    if collection in _ENCRYPTED_SQLITE_COLLECTIONS:
        return f"{index:012d}"
    if isinstance(item, dict):
        authority_id = {"permission_grants": "grant_id", "boundary_permits": "permit_id"}.get(collection)
        if authority_id is not None and (identity := item.get(authority_id)):
            return str(identity)
        if collection == "task_frames" and isinstance(item.get("frame_id"), str) and item["frame_id"]:
            return item["frame_id"]
        if collection == "builder_route_observations":
            observation_id = item.get("observation_id")
            if isinstance(observation_id, str) and observation_id:
                return observation_id
        if collection == "conversation_events":
            event_id = item.get("event_id")
            if isinstance(event_id, str) and event_id:
                return event_id
            # Conversation events are append-only history. Most chat/session
            # events do not have an event_id, and using conversation_id here
            # collapses every event in a chat into one SQLite row after restart.
            created_at = item.get("created_at")
            event_type = item.get("event_type")
            if isinstance(created_at, str) and created_at:
                stable_payload = json.dumps(item, sort_keys=True, default=str, separators=(",", ":"))
                digest = hashlib.sha256(stable_payload.encode("utf-8")).hexdigest()[:16]
                if isinstance(event_type, str) and event_type:
                    return f"{created_at}:{event_type}:{digest}"
                return f"{created_at}:{digest}"
            return _undated_key(item)
        for key in (
            "approval_id",
            "grant_id",
            "permit_id",
            "rule_id",
            "action_id",
            "proposal_id",
            "task_id",
            "mission_id",
            "entry_id",
            "turn_id",
            "branch_id",
            "conversation_id",
            "run_id",
            "capsule_id",
            "skill_id",
            "frame_id",
            "event_id",
            "record_id",
            "observation_id",
        ):
            value = item.get(key)
            if isinstance(value, str) and value:
                return value
    if collection in _SQLITE_HISTORY_COLLECTIONS:
        return _undated_key(item)
    return f"{index:012d}"


def _undated_key(item: object) -> str:
    """The key of a history row without an id or a date.

    Its position is no key: a start does not load every row, so the same position can belong to an old one.
    """
    payload = json.dumps(item, sort_keys=True, default=str, separators=(",", ":"))
    return "undated:" + hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _validate_sqlite_runtime_row(collection: str, decoded: dict[str, object]) -> None:
    payload: dict[str, object] = {
        "format_version": RUNTIME_STORE_FORMAT_VERSION,
        **{key: [] for key in _RUNTIME_STORE_COLLECTION_KEYS},
    }
    payload[collection] = [decoded]
    _runtime_store_from_payload(payload)


def _encode_sqlite_history_snapshot(target: Path, store: RuntimeStore) -> dict[str, dict[str, str]]:
    # Take the local rows only for the read comparison. The checkpoint builds
    # and encodes its final payload separately after merging durable changes.
    history = {
        "events": map(_serialize_event, store.list_events()),
        "audit_records": map(_serialize_audit, store.list_audit_records()),
        "conversation_events": list(store.conversation_events),
    }
    return {
        collection: {
            _sqlite_collection_item_key(collection, index, row):
                _encode_sqlite_runtime_payload(collection, target, row)
            for index, row in enumerate(rows)
        }
        for collection, rows in history.items()
    }


def _conversation_head_is_stale(current, previous_turn_id, read_turn):
    if current is None:
        return bool(previous_turn_id)
    if current.turn_id == previous_turn_id or current.parent_turn_id == previous_turn_id:
        return False
    ancestor = read_turn(previous_turn_id) if previous_turn_id else None
    if ancestor and _parse_dt(ancestor.get("created_at")) > current.created_at:
        return True
    for _ in range(64):
        if not ancestor:
            break
        if ancestor.get("turn_id") == current.turn_id:
            return True
        parent = ancestor.get("parent_turn_id")
        ancestor = read_turn(parent) if parent else None
    return False


def _merge_conversation_checkpoint_row(conn, store, target, collection, current_raw, previous_raw):
    """Protect newer scoped writes when an older process checkpoints its store."""
    current, previous = json.loads(current_raw), json.loads(previous_raw)
    if collection == "conversation_turns":
        if current["status"] in _OPEN_CONVERSATION_TURN_STATES and previous.get("status") not in _OPEN_CONVERSATION_TURN_STATES:
            return previous_raw
    elif collection == "conversation_branches":
        if current["status"] == "active" and previous.get("status") != "active":
            return previous_raw
    elif collection == "conversation_heads":
        def read_turn(turn_id):
            row = conn.execute(
                "SELECT payload FROM conversation_events WHERE collection='conversation_turns' AND item_key=?",
                (turn_id,),
            ).fetchone()
            return json.loads(row[0]) if row else None

        active = store.get_conversation_turn(current.get("active_turn_id"))
        if _conversation_head_is_stale(active, previous.get("active_turn_id"), read_turn):
            return previous_raw
    else:
        field = "idempotency_keys" if collection == "conversation_commits" else "ingress_ids"
        current[field] = sorted(set(current[field]) | set(previous.get(field) or ()))
        return _encode_sqlite_runtime_payload(collection, target, current)
    return current_raw


# Rows just before the saved position are compared again, for a record that got a late detail.
_HISTORY_RECHECK_ROWS = 256


class SavedHistory(NamedTuple):
    """One history list as the last commit left it, in memory and in the database, which can hold more rows.

    The database side proves that nobody removed, replaced or renumbered the saved rows.
    Any difference sends the save back to the full comparison.
    """

    position: int
    last_item: object
    row_count: int
    last_rowid: int
    last_row: tuple[str, str] | None


class _HistoryChanged(Exception):
    """Rows that were already saved are not the same any more."""


def _history_position(items: list, mark: SavedHistory) -> bool:
    return mark.position <= len(items) and (mark.position == 0 or items[mark.position - 1] is mark.last_item)


def _known_history(store: RuntimeStore, target: Path) -> dict[str, SavedHistory] | None:
    """The marks of this store for this database, or None when the lists were replaced or never saved."""
    path, marks = store._saved_history or (None, {})
    if path != str(target.resolve()) or not target.exists():
        return None
    return marks if all(_history_position(getattr(store, name), marks[name])
                        for name in _SQLITE_HISTORY_COLLECTIONS) else None


def _encode_history_tail(target: Path, store: RuntimeStore, collection: str, start: int) -> tuple[int, dict[str, str]]:
    serialize = {"events": _serialize_event, "audit_records": _serialize_audit}.get(collection, dict)
    items = getattr(store, collection)
    end = len(items)
    start = max(0, start - _HISTORY_RECHECK_ROWS)
    for attempt in range(3):
        try:
            rows = {}
            for index, item in enumerate(items[start:end], start):
                row = serialize(item)
                key = _sqlite_collection_item_key(collection, index, row)
                rows[key] = _encode_sqlite_runtime_payload(collection, target, row)
            return end, rows
        except RuntimeError:
            # Another thread is still adding a detail to its newest record.
            if attempt == 2:
                raise
    raise AssertionError("unreachable")


def _measure_history(conn: sqlite3.Connection, collection: str, position: int, last_item: object) -> SavedHistory:
    table = _SQLITE_RUNTIME_TABLES[collection]
    count, rowid = conn.execute(
        f"SELECT COUNT(*), COALESCE(MAX(rowid), 0) FROM {table} WHERE collection = ?", (collection,)).fetchone()
    row = conn.execute(f"SELECT item_key, payload FROM {table} WHERE rowid = ?", (rowid,)).fetchone()
    return SavedHistory(position, last_item, count, rowid, tuple(row) if row else None)


def _saved_history_rows(conn, collection, rows) -> dict[str, str]:
    """What the database holds of these rows, by key. Everything else in the list is none of this save's business."""
    table, saved, keys = _SQLITE_RUNTIME_TABLES[collection], {}, list(rows)
    for start in range(0, len(keys), 500):
        batch = keys[start:start + 500]
        saved.update((str(key), str(payload)) for key, payload in conn.execute(
            f"SELECT item_key, payload FROM {table} WHERE collection = ? AND item_key IN ({','.join('?' * len(batch))})",
            (collection, *batch)))
    for key in keys:
        # Earlier versions saved such a row under its position. It is not written a second time.
        if key.startswith("undated:") and key not in saved and conn.execute(
                f"SELECT 1 FROM {table} WHERE collection = ? AND payload = ?", (collection, rows[key])).fetchone():
            saved[key] = rows[key]
    return saved


def _write_new_history(conn, target, collection, mark, rows, now) -> list[dict[str, object]]:
    """Write the new rows of one list. Return those that another process saved since the last commit."""
    table = _SQLITE_RUNTIME_TABLES[collection]
    count, = conn.execute(f"SELECT COUNT(*) FROM {table} WHERE collection = ? AND rowid <= ?",
                          (collection, mark.last_rowid)).fetchone()
    last_row = conn.execute(f"SELECT item_key, payload FROM {table} WHERE rowid = ?", (mark.last_rowid,)).fetchone()
    if count != mark.row_count or (tuple(last_row) if last_row else None) != mark.last_row:
        raise _HistoryChanged(collection)
    others = []
    for key, raw in conn.execute(f"SELECT item_key, payload FROM {table} WHERE collection = ? AND rowid > ? ORDER BY rowid",
                                 (collection, mark.last_rowid)):
        if key not in rows:
            try:
                decoded = _decode_sqlite_runtime_payload(collection, target, decrypt_chat_row(target, raw))
                _validate_sqlite_runtime_row(collection, decoded)
            except Exception:
                logger.warning("Unreadable %s row left in place (item_key=%s)", collection, key, exc_info=True)
            else:
                if not stays_on_disk(collection, decoded):
                    others.append(decoded)
    saved = _saved_history_rows(conn, collection, rows)
    conn.executemany(
        f"INSERT OR REPLACE INTO {table} (collection,item_key,payload,updated_at) VALUES (?,?,?,?)",
        [(collection, key, raw, now)
         for key, raw in rows.items() if not same_chat_row(target, saved.get(key), raw)])
    return others


def _add_history_from_others(store: RuntimeStore, others: dict[str, list[dict[str, object]]]) -> None:
    from nullion.runtime_store import _normalize_conversation_event_record

    store.events.extend(map(_deserialize_event, others.get("events", ())))
    store.audit_records.extend(map(_deserialize_audit, others.get("audit_records", ())))
    # These rows are history of another process, so nothing that observes this turn hears of them.
    rows = list(map(_normalize_conversation_event_record, others.get("conversation_events", ())))
    store.conversation_events.extend(rows)
    store.index_saved_conversation_events(rows)


def _save_runtime_store_sqlite(
    store: RuntimeStore,
    path: str | Path,
    *,
    merge_existing: bool = True,
    payload: dict[str, object] | None = None,
) -> Path:
    from nullion.chat_deletion import forget_deleted_messages

    forget_deleted_messages(store, path)
    # Records missing here may have been removed on purpose, so only a merge that is owed is forced.
    merge_existing = merge_existing or store._merge_owed
    if (marks := _known_history(store, Path(path))) is not None:
        try:
            return _commit_runtime_store_sqlite(store, path, merge_existing=merge_existing, payload=payload, marks=marks)
        except _HistoryChanged as changed:
            logger.info("Saved %s rows changed outside this process; comparing all history once", changed)
            store._saved_history = None
            merge_existing = True
    return _commit_runtime_store_sqlite(store, path, merge_existing=merge_existing, payload=payload)


def _commit_runtime_store_sqlite(
    store: RuntimeStore,
    path: str | Path,
    *,
    merge_existing: bool,
    payload: dict[str, object] | None,
    marks: dict[str, SavedHistory] | None = None,
) -> Path:
    target = Path(path)
    incremental = marks is not None
    started_at = perf_counter()
    merge_ms = 0.0
    merged_previous = merge_failed = False
    if merge_existing and target.exists():
        merge_started_at = perf_counter()
        # Unreadable encrypted memory must never be replaced by a stale/empty snapshot.
        verified_memory = read_persisted_memory_entries(target)
        matching_history = None
        try:
            matching_history = None if incremental else _encode_sqlite_history_snapshot(target, store)
        except (TypeError, ValueError, RuntimeError):
            logger.debug("Runtime history comparison unavailable; using full merge", exc_info=True)
        try:
            previous_store = _load_runtime_store_sqlite_collections(
                target,
                tuple(name for name in _MERGED_SQLITE_COLLECTIONS
                      if not incremental or name not in _SQLITE_HISTORY_COLLECTIONS),
                matching_history=matching_history,
            )
            if verified_memory is not None:
                previous_store.user_facts.clear()
                previous_store.preferences.clear()
                previous_store.environment_facts.clear()
                for entry in verified_memory:
                    previous_store._user_memory_collection_for_kind(entry.kind)[entry.entry_id] = entry
            _merge_previous_checkpoint_records(store, previous_store, target)
            _merge_doctor_actions(store, previous_store, _known_doctor_actions(store, target))
            _merge_tasks(store, previous_store, target)
            merged_previous = True
        except Exception:
            merge_failed = True
            logger.warning("Could not read the saved records of other processes; the next save tries again", exc_info=True)
        merge_ms = (perf_counter() - merge_started_at) * 1000
    payload_started_at = perf_counter()
    if payload is None or merged_previous or not (incremental or payload.keys() >= set(_SQLITE_HISTORY_COLLECTIONS)):
        payload = build_runtime_store_payload(store, history=not incremental)
    tails = {name: _encode_history_tail(target, store, name, mark.position) for name, mark in (marks or {}).items()}
    positions = {name: tails[name][0] if incremental else len(payload[name]) for name in _SQLITE_HISTORY_COLLECTIONS}
    payload_ms = (perf_counter() - payload_started_at) * 1000
    target.parent.mkdir(parents=True, exist_ok=True)
    now = datetime.now(UTC).isoformat()
    # Encoding can traverse large tool histories and encrypted memory. Finish
    # it before acquiring a SQLite write transaction so readers remain usable.
    encoded_collections = []
    memory_cipher = None
    for table_name, collections in _SQLITE_RUNTIME_COLLECTIONS_BY_TABLE.items():
        for collection in collections:
            if collection in tails:
                continue
            rows = payload.get(collection, [])
            if not isinstance(rows, list):
                rows = []
            if rows and collection in _ENCRYPTED_SQLITE_COLLECTIONS and memory_cipher is None:
                memory_cipher = _runtime_memory_cipher_for(target)
            encoded_rows = {
                _sqlite_collection_item_key(collection, index, row):
                    _encode_sqlite_runtime_payload(collection, target, row, memory_cipher)
                for index, row in enumerate(rows)
            }
            encoded_collections.append((table_name, collection, encoded_rows))
    sqlite_write_started_at = perf_counter()
    with sqlite_connection(str(target), timeout=10) as conn:
        keep_database_private(target)
        # Backups remain self-contained SQLite files.
        conn.execute("PRAGMA journal_mode=DELETE")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.executescript(_sqlite_runtime_ddl())

        def saved_rows(table_name, collection):
            return {
                str(item_key): str(row_payload)
                for item_key, row_payload in conn.execute(
                    f"SELECT item_key, payload FROM {table_name} WHERE collection = ?",
                    (collection,),
                )
            }

        # Read the long lists before taking the write lock, and again only if somebody wrote meanwhile.
        version = conn.execute("PRAGMA data_version").fetchone()[0]
        history = {name: rows for _, name, rows in encoded_collections if name in _SQLITE_HISTORY_COLLECTIONS}
        scanned = {name: _saved_history_rows(conn, name, rows) for name, rows in history.items()}
        waiting_started_at = perf_counter()
        conn.execute("BEGIN IMMEDIATE")
        lock_wait_ms = (perf_counter() - waiting_started_at) * 1000
        if conn.execute("PRAGMA data_version").fetchone()[0] != version:
            scanned.clear()
        others = {name: _write_new_history(conn, target, name, marks[name], rows, now)
                  for name, (_, rows) in tails.items()}
        mutations = []
        native_reminder_ids = {str(row[0]).removeprefix("native_reminder:") for row in conn.execute(
            "SELECT key FROM runtime_meta WHERE key GLOB 'native_reminder:*'")}
        # Compare before dirtying pages. In rollback-journal mode, cache spills
        # otherwise keep an exclusive reader lock during later history scans.
        for table_name, collection, encoded_rows in encoded_collections:
            existing_rows = scanned.pop(collection, None)
            if existing_rows is None:
                existing_rows = (_saved_history_rows(conn, collection, encoded_rows) if collection in history
                                 else saved_rows(table_name, collection))
            # After a failed merge, a missing row can belong to another process.
            stale_keys = (set() if merge_failed or collection in _SQLITE_APPEND_ONLY_COLLECTIONS
                          else set(existing_rows) - set(encoded_rows))
            changed_rows = []
            for item_key, row_payload in encoded_rows.items():
                previous = existing_rows.get(item_key)
                if same_chat_row(target, previous, row_payload):
                    continue
                if previous is not None and merged_previous and collection == "audit_records":
                    continue  # Another process revised it. The merge doesn't load it, so memory still holds the old version.
                if previous is not None and collection in _CONVERSATION_STATE_COLLECTIONS:
                    try:
                        row_payload = _merge_conversation_checkpoint_row(
                            conn, store, target, collection, row_payload, readable_or_stored(target, previous),
                        )
                    except (TypeError, ValueError, KeyError):
                        logger.debug("Could not reconcile existing %s row", collection, exc_info=True)
                if not same_chat_row(target, previous, row_payload):
                    changed_rows.append((collection, item_key, row_payload, now))
            if collection in {"scheduled_tasks", "reminders"}:
                # The current DB pair owns native reminder state, including
                # deletion tombstones and delivery claims. A snapshot may have
                # started before that commit or come from a stale process.
                stale_keys.difference_update(native_reminder_ids)
                changed_rows = [row for row in changed_rows if row[1] not in native_reminder_ids]
            mutations.append((table_name, collection, stale_keys, changed_rows))
        conn.execute("INSERT OR REPLACE INTO runtime_meta (key, value) VALUES (?, ?)",
                     ("format_version", str(RUNTIME_STORE_FORMAT_VERSION)))
        conn.execute("INSERT OR REPLACE INTO runtime_meta (key,value) VALUES (?,?)",
                     ("memory_revision", uuid4().hex))
        for table_name, collection, stale_keys, changed_rows in mutations:
            if stale_keys:
                conn.executemany(f"DELETE FROM {table_name} WHERE collection = ? AND item_key = ?",
                    [(collection, item_key) for item_key in stale_keys])
            if changed_rows:
                conn.executemany(f"INSERT OR REPLACE INTO {table_name} (collection,item_key,payload,updated_at) VALUES (?,?,?,?)",
                    changed_rows)
        measured = {}
        for name, position in positions.items() if incremental or not merge_failed else ():
            items = getattr(store, name)
            if position <= len(items):
                measured[name] = _measure_history(conn, name, position, items[position - 1] if position else None)
        commit_started_at = perf_counter()
    # The commit waits until no other process is reading.
    commit_ms = (perf_counter() - commit_started_at) * 1000
    _add_history_from_others(store, others)
    # Only a finished commit moves the marks. After a failed one the same rows are written again.
    store._saved_history = ((str(target.resolve()), measured)
                            if len(measured) == len(_SQLITE_HISTORY_COLLECTIONS) else None)
    store._merge_owed = merge_failed
    _remember_doctor_actions(store, target, (row["action_id"] for row in payload.get("doctor_actions", ())))
    if not merge_failed:
        _remember_saved_tasks(store, target, (row["frame_id"] for row in payload.get("task_frames", ())),
                              {row["conversation_id"]: row["frame_id"] for row in payload.get("active_task_frames", ())})
    sqlite_write_ms = (perf_counter() - sqlite_write_started_at) * 1000
    record_count = sum(
        len(rows) if isinstance(rows, list) else 0
        for rows in payload.values()
    ) + sum(len(rows) for _, rows in tails.values())
    _log_runtime_sqlite_timing("save", started_at, target, records=record_count)
    _mark_memory_snapshot_persisted(store, payload)
    store._memory_checkpoint_path = target
    total_ms = (perf_counter() - started_at) * 1000
    if total_ms >= RUNTIME_CHECKPOINT_SLOW_MS:
        logger.warning(
            "runtime checkpoint phase timing path=%s total_ms=%.1f merge_ms=%.1f payload_ms=%.1f sqlite_write_ms=%.1f lock_wait_ms=%.1f commit_ms=%.1f records=%s merge_existing=%s incremental=%s",
            target.name,
            total_ms,
            merge_ms,
            payload_ms,
            sqlite_write_ms,
            lock_wait_ms,
            commit_ms,
            record_count,
            merge_existing,
            incremental,
        )
    return target


def _conversation_checkpoint_state_rows(store, conversation_id, conn, path, receipt_turn_ids=()):
    """Snapshot one current thread without scanning unrelated runtime history."""
    def persisted(collection, identity):
        table = _SQLITE_RUNTIME_TABLES[collection]
        row = conn.execute(f"SELECT payload FROM {table} WHERE collection=? AND item_key=?",
                           (collection, identity)).fetchone()
        if row is None and collection == "task_frames":
            row = conn.execute(f"SELECT payload FROM {table} WHERE collection=? "
                "AND json_extract(payload, '$.frame_id')=? ORDER BY json_extract(payload, '$.updated_at') DESC LIMIT 1",
                (collection, identity)).fetchone()
        return json.loads(readable_or_stored(path, row[0])) if row else None

    # A stopped frame is no longer in active_task_frames. Persist its explicit
    # identity as well as clearing the active pointer, including background
    # frames which do not own a chat head.
    closed_rows = []
    for collection, key, values in (
        ("conversation_commits", "idempotency_keys", store.list_committed_idempotency_keys(conversation_id)),
        ("conversation_ingress_ids", "ingress_ids", store.list_conversation_ingress_ids(conversation_id)),
    ):
        previous = persisted(collection, conversation_id) or {}
        closed_rows.append((collection, {"conversation_id": conversation_id,
                                  key: sorted(set(previous.get(key) or ()) | set(values))}))
    seen_closed = set()
    for event in store.list_recent_conversation_events(conversation_id, limit=128):
        if event.get("event_type") != "conversation.session_stopped":
            continue
        identity = event.get("frame_id")
        frame = store.task_frames.get(identity) if isinstance(identity, str) else None
        if frame is None or frame.conversation_id != conversation_id or identity in seen_closed:
            continue
        seen_closed.add(identity)
        payload = _serialize_task_frame(frame)
        if payload.get("status") != "cancelled":
            continue
        previous = persisted("task_frames", identity)
        if not previous or str(previous.get("updated_at") or "") <= str(payload.get("updated_at") or ""):
            closed_rows.append(("task_frames", payload))
    rows = closed_rows
    seen_turns = set()
    seen_branches = set()

    def append_turn_state(turn):
        if turn is None or turn.conversation_id != conversation_id or turn.turn_id in seen_turns:
            return
        seen_turns.add(turn.turn_id)
        payload = _serialize_conversation_turn(turn)
        previous = persisted("conversation_turns", turn.turn_id)
        if (previous and payload["status"] in _OPEN_CONVERSATION_TURN_STATES
                and previous.get("status") not in _OPEN_CONVERSATION_TURN_STATES):
            payload = previous
        rows.append(("conversation_turns", payload))
        if turn.branch_id in seen_branches:
            return
        seen_branches.add(turn.branch_id)
        branch = store.get_conversation_branch(turn.branch_id)
        if branch is not None and branch.conversation_id == conversation_id:
            payload = _serialize_conversation_branch(branch)
            previous = persisted("conversation_branches", turn.branch_id)
            if previous and payload["status"] == "active" and previous.get("status") != "active":
                payload = previous
            rows.append(("conversation_branches", payload))

    # Queued receipts may include finished turns on several branches. Save each
    # turn with its reply even when the active head has already moved on.
    for identity in receipt_turn_ids:
        append_turn_state(store.get_conversation_turn(identity))
    head = store.get_conversation_head(conversation_id)
    if not head or not head.get("active_turn_id"):
        return rows
    current = store.get_conversation_turn(head["active_turn_id"])
    if current is None or current.conversation_id != conversation_id:
        return rows
    previous_head = persisted("conversation_heads", conversation_id)
    stale_head = bool(previous_head and _conversation_head_is_stale(
        current, previous_head.get("active_turn_id"), lambda turn_id: persisted("conversation_turns", turn_id),
    ))
    if not stale_head:
        rows.append(("conversation_heads", _serialize_conversation_head(conversation_id, head)))
    seen = set()
    for _ in range(64):
        if current is None or current.turn_id in seen or current.conversation_id != conversation_id:
            break
        seen.add(current.turn_id)
        append_turn_state(current)
        current = store.get_conversation_turn(current.parent_turn_id) if current.parent_turn_id else None
    frame_id = store.active_task_frames.get(conversation_id)
    frame = store.task_frames.get(frame_id) if frame_id else None
    if not stale_head and frame is not None and frame.conversation_id == conversation_id:
        payload = _serialize_task_frame(frame)
        previous = persisted("task_frames", _sqlite_collection_item_key("task_frames", 0, payload))
        if previous and str(previous.get("updated_at") or "") > str(payload.get("updated_at") or ""):
            payload = previous
        rows.append(("task_frames", payload))
        reset = conn.execute("SELECT payload FROM conversation_events WHERE collection=? "
            "AND json_extract(payload, '$.conversation_id')=? "
            "AND json_extract(payload, '$.event_type') IN (?,?) "
            "ORDER BY json_extract(payload, '$.created_at') DESC LIMIT 1",
            ("conversation_events", conversation_id, "conversation.session_reset", "conversation.session_stopped")).fetchone()
        reset_at = _parse_dt(json.loads(reset[0]).get("created_at")) if reset else None
        updated_at = _parse_dt(payload.get("updated_at"))
        if reset_at is None or (updated_at is not None and updated_at > reset_at):
            rows.append(("active_task_frames", _serialize_active_task_frame(conversation_id, str(payload["frame_id"]))))
    return rows



def read_runtime_status_store(path: str | Path) -> RuntimeStore:
    """Read the committed records used by the status command, without history."""
    return _read_runtime_snapshot(path, (
        "capsules", "mini_agent_runs", "doctor_actions", "sentinel_escalations",
        "approval_requests", "permission_grants", "missions",
    ))


def read_runtime_access_store(path: str | Path) -> RuntimeStore:
    """Read saved access records without replacing the live runtime state."""
    return _read_runtime_snapshot(path, ("approval_requests", "permission_grants"))


def read_approval_checkpoint(path: str | Path, approval_id: str) -> RuntimeStore:
    """Fetch the reviewed action and continuation from one committed snapshot."""
    return _read_runtime_snapshot(path, ("approval_requests", "suspended_turns"), item_key=approval_id)


def _read_runtime_snapshot(path: str | Path, collections: tuple[str, ...], *,
                           item_key: str | None = None) -> RuntimeStore:
    source = Path(path)
    if not _is_sqlite_runtime_path(source):
        with source.open(encoding="utf-8") as checkpoint:
            legacy = json.load(checkpoint)
        if not isinstance(legacy, dict):
            raise ValueError("Invalid runtime store JSON")
        return _runtime_store_from_payload({
            key: legacy[key] for key in (*collections, "format_version") if key in legacy
        })
    payload: dict[str, object] = {}
    with sqlite_connection(source.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.2) as conn:
        conn.execute("BEGIN")
        for collection in collections:
            table = _SQLITE_RUNTIME_TABLES[collection]
            query = f"SELECT payload FROM {table} WHERE collection = ?"
            params = (collection,)
            if item_key is not None:
                query += " AND item_key = ?"
                params += (item_key,)
            payload[collection] = [json.loads(raw) for (raw,) in conn.execute(query, params)]
    return _runtime_store_from_payload(payload)


def read_runtime_reminders(path: str | Path):
    """Read only reminder state, without loading history or touching the schema."""
    source = Path(path)
    with sqlite_connection(source.resolve().as_uri() + "?mode=ro", uri=True, timeout=10) as conn:
        conn.execute("BEGIN")
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name IN (?,?)",
            ("reminders_crons", "runtime_meta"))}
        if tables != {"reminders_crons", "runtime_meta"}:
            return None
        reminders = {}
        tasks = {}
        for collection, payload in conn.execute(
                "SELECT collection,payload FROM reminders_crons WHERE collection IN (?,?)",
                ("reminders", "scheduled_tasks")):
            data = json.loads(payload)
            if collection == "reminders":
                row = _deserialize_reminder(data)
                reminders[row.task_id] = row
            else:
                row = _deserialize_scheduled_task(data)
                tasks[row.task_id] = row
        native_ids = {str(row[0]).removeprefix("native_reminder:") for row in conn.execute(
            "SELECT key FROM runtime_meta WHERE key GLOB 'native_reminder:*'")}
    return reminders, {key: value for key, value in tasks.items() if key in reminders}, native_ids


def commit_runtime_reminder(path: str | Path, *, task_id: str,
                            task: ScheduledTask | None, reminder: ReminderRecord | None,
                            previous_reminder: ReminderRecord | None,
                            timeout_seconds: float = 10) -> Path:
    """Atomically commit one reminder pair, with optimistic concurrency control.

    SQLite owns this short write; do not wait for the full-snapshot file lock
    while another thread encodes history or makes a backup. A native ownership
    marker prevents that older snapshot from overwriting or resurrecting it.
    """
    target = Path(path)
    if not _is_sqlite_runtime_path(target):
        raise ValueError("Targeted reminder persistence requires SQLite")
    if not task_id or (task is None) != (reminder is None):
        raise ValueError("A reminder and its scheduled task must be committed together")
    if any(row is not None and row.task_id != task_id for row in (task, reminder, previous_reminder)):
        raise ValueError("Reminder identity does not match the scheduled task")
    if reminder is None and previous_reminder is None:
        raise ValueError("Deleting a reminder requires its current version")
    target.parent.mkdir(parents=True, exist_ok=True)
    now = datetime.now(UTC).isoformat()
    with sqlite_connection(str(target), timeout=timeout_seconds) as conn:
        conn.executescript(_sqlite_runtime_ddl())
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT payload FROM reminders_crons WHERE collection=? AND item_key=?",
            ("reminders", task_id)).fetchone()
        current = _deserialize_reminder(json.loads(row[0])) if row else None
        if current != previous_reminder:
            raise ValueError("The reminder changed before this update; refresh its current state and retry")
        from nullion.cron_changes import record_reminder_change
        record_reminder_change(conn, before=current, after=reminder)
        if reminder is not None:
            if previous_reminder is None and conn.execute(
                    "SELECT 1 FROM reminders_crons WHERE collection=? AND item_key=?",
                    ("scheduled_tasks", task_id)).fetchone():
                raise ValueError("The scheduled task identity is already in use")
            conn.executemany("INSERT OR REPLACE INTO reminders_crons "
                "(collection,item_key,payload,updated_at) VALUES (?,?,?,?)", [
                    ("scheduled_tasks", task_id, json.dumps(_serialize_scheduled_task(task), sort_keys=True), now),
                    ("reminders", task_id, json.dumps(_serialize_reminder(reminder), sort_keys=True), now)])
        else:
            conn.execute("DELETE FROM reminders_crons WHERE item_key=? AND collection IN (?,?)",
                (task_id, "scheduled_tasks", "reminders"))
        conn.execute("INSERT OR REPLACE INTO runtime_meta (key,value) VALUES (?,?)",
            ("native_reminder:" + task_id, now))
        conn.execute("INSERT OR REPLACE INTO runtime_meta (key,value) VALUES (?,?)",
            ("format_version", str(RUNTIME_STORE_FORMAT_VERSION)))
    return target


def checkpoint_pending_approvals(store: RuntimeStore, path: str | Path, approval_ids: Iterable[str],
                                 *, timeout_seconds: float = 10,
                                 pause_records_by_approval: Mapping[str, Mapping[str, object]] | None = None) -> Path:
    """Commit exact pending approvals and continuations before notifying users.

    Never serialize unrelated history or resurrect an independently decided
    approval. Full snapshots remain the background coordinator's responsibility.
    """
    target = Path(path)
    if not _is_sqlite_runtime_path(target):
        return save_runtime_store(store, target, merge_existing=True)
    deadline = perf_counter() + max(0.0, timeout_seconds)
    snapshots = []
    for identity in dict.fromkeys(approval_ids):
        approval = store.get_approval_request(identity)
        if approval is None or approval.status is not ApprovalStatus.PENDING:
            continue
        suspended = store.get_suspended_turn(identity)
        snapshots.append((_serialize_approval(approval),
                          _serialize_suspended_turn(suspended) if suspended is not None else None))
    if not snapshots:
        return target
    target.parent.mkdir(parents=True, exist_ok=True)
    now = datetime.now(UTC).isoformat()
    with _runtime_store_file_lock(target, timeout_seconds=max(0.0, deadline - perf_counter())), \
            sqlite_connection(str(target), timeout=max(0.0, deadline - perf_counter())) as conn:
        conn.executescript(_sqlite_runtime_ddl())
        conn.execute("BEGIN IMMEDIATE")
        for approval, suspended in snapshots:
            identity = approval["approval_id"]
            previous = conn.execute("SELECT payload FROM approvals WHERE collection=? AND item_key=?",
                                    ("approval_requests", identity)).fetchone()
            if previous and json.loads(previous[0]).get("status") != ApprovalStatus.PENDING.value:
                continue
            for collection, payload in (("approval_requests", approval), ("suspended_turns", suspended)):
                if payload is None:
                    continue
                table = _SQLITE_RUNTIME_TABLES[collection]
                if collection == "suspended_turns":
                    previous = conn.execute(f"SELECT payload FROM {table} WHERE collection=? AND item_key=?",
                                            (collection, identity)).fetchone()
                    saved = _saved_suspended_turn(target, previous)
                    if saved is not None:
                        incoming = _deserialize_suspended_turn(payload)
                        if _suspension_merge_value(incoming, saved) is saved:
                            continue
                conn.execute(f"INSERT OR REPLACE INTO {table} (collection,item_key,payload,updated_at) VALUES (?,?,?,?)",
                             (collection, identity, _encode_sqlite_runtime_payload(collection, target, payload), now))
            serializers = {"doctor_signals": _serialize_signal, "events": _serialize_event,
                           "audit_records": _serialize_audit, "doctor_recommendations": dict, "doctor_actions": dict}
            for collection, record in (pause_records_by_approval or {}).get(identity, {}).items():
                payload = serializers[collection](record)
                key = _sqlite_collection_item_key(collection, 0, payload)
                if key == "000000000000":
                    # Older Doctor signal/recommendation objects have no IDs.
                    key = f"approval:{identity}"
                table = _SQLITE_RUNTIME_TABLES[collection]
                conn.execute(f"INSERT OR IGNORE INTO {table} (collection,item_key,payload,updated_at) VALUES (?,?,?,?)",
                             (collection, key, _encode_sqlite_runtime_payload(collection, target, payload), now))
    return target


def checkpoint_research_budget_pause(store, path, approval_id, doctor_records):
    """Retry the identical pause once when an unrelated writer holds the lock."""
    pause_records = {approval_id: doctor_records}
    try:
        return checkpoint_pending_approvals(store, path, [approval_id], pause_records_by_approval=pause_records)
    except sqlite3.OperationalError as error:
        primary_code = getattr(error, "sqlite_errorcode", 0) & 0xff
        if primary_code not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            raise
    # This path already consumed one bounded lock wait. The retry performs no
    # model, tool, approval creation, or unrelated full snapshot work.
    return checkpoint_pending_approvals(store, path, [approval_id], timeout_seconds=12,
                                       pause_records_by_approval=pause_records)


_APPROVAL_DECISION_FIRST_WAIT = 0.1
_APPROVAL_DECISION_RETRY_WAIT = 10.0
_APPROVAL_DECISION_COLLECTIONS = (
    ("permission_grants", _serialize_permission_grant, _deserialize_permission_grant),
    ("boundary_permits", _serialize_boundary_permit, _deserialize_boundary_permit),
    ("boundary_policy_rules", _serialize_boundary_policy_rule, _deserialize_boundary_policy_rule),
    ("missions", _serialize_mission, _deserialize_mission),
)


def checkpoint_ordinary_approval_decision(
    store: RuntimeStore,
    path: Path,
    expected: ApprovalRequest,
    decide: Callable[[RuntimeStore], ApprovalRequest],
    *,
    reconsider_denied: bool = False,
) -> tuple[ApprovalRequest, bool]:
    """Retry storage contention before publishing any approval or authority."""
    from nullion.approvals import ApprovalDecisionBusy

    for timeout in (_APPROVAL_DECISION_FIRST_WAIT, _APPROVAL_DECISION_RETRY_WAIT):
        try:
            return _commit_ordinary_approval_decision(
                store, path, expected, decide, reconsider_denied=reconsider_denied, timeout=timeout)
        except sqlite3.OperationalError as error:
            code = getattr(error, "sqlite_errorcode", None)
            if not isinstance(code, int) or code & 0xff not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                raise
            contention = error
    logger.warning("Approval decision storage contention approval_id=%s lock=%s sqlite_code=%s",
                   expected.approval_id, type(contention).__name__, getattr(contention, "sqlite_errorname", None))
    raise ApprovalDecisionBusy() from contention


def _commit_ordinary_approval_decision(store, path, expected, decide, *, reconsider_denied, timeout):
    from nullion.approvals import ApprovalDecisionConflict

    identity = expected.approval_id
    deadline = perf_counter() + timeout
    staged = RuntimeStore()
    durable_collections = {}
    changed = False
    with _runtime_store_file_lock(path, timeout_seconds=max(0.0, deadline - perf_counter())):
        with sqlite_connection(str(path), timeout=max(0.0, deadline - perf_counter())) as conn:
            conn.executescript(_sqlite_runtime_ddl())
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT payload FROM approvals WHERE collection='approval_requests' AND item_key=?",
                               (identity,)).fetchone()
            if row is None and expected.status is not ApprovalStatus.PENDING:
                raise KeyError(identity)
            approval = _deserialize_approval(json.loads(row[0])) if row else expected
            if (approval.requested_by, approval.action, approval.resource, approval.request_kind, approval.created_at) != (
                expected.requested_by, expected.action, expected.resource, expected.request_kind, expected.created_at
            ):
                raise ApprovalDecisionConflict("This approval changed. Refresh the review and choose again.")
            same_review = _encode_sqlite_runtime_payload("approval_requests", path, _serialize_approval(approval)) == (
                _encode_sqlite_runtime_payload("approval_requests", path, _serialize_approval(expected)))
            can_decide = approval.status is ApprovalStatus.PENDING or (
                reconsider_denied and approval.status is ApprovalStatus.DENIED and same_review
            )
            if can_decide and not same_review:
                raise ApprovalDecisionConflict("This approval changed. Refresh the review and choose again.")

            initializing = conn.execute("SELECT 1 FROM runtime_meta WHERE key='format_version'").fetchone() is None
            for collection, _, deserialize in _APPROVAL_DECISION_COLLECTIONS:
                table = _SQLITE_RUNTIME_TABLES[collection]
                durable = {}
                records = getattr(staged, collection)
                for old_key, payload in conn.execute(
                    f"SELECT item_key,payload FROM {table} WHERE collection=? ORDER BY rowid", (collection,)
                ):
                    data = json.loads(payload)
                    key = _sqlite_collection_item_key(collection, 0, data)
                    saved = deserialize(data)
                    durable[key] = (old_key, saved)
                    records[key] = saved
                if initializing:
                    for key, value in getattr(store, collection).items():
                        records.setdefault(key, value)
                durable_collections[collection] = durable

            staged.approval_requests.update(store.approval_requests)
            for (payload,) in conn.execute(
                "SELECT a.payload FROM approvals a WHERE a.collection='approval_requests' AND a.item_key IN ("
                "SELECT json_extract(g.payload,'$.approval_id') FROM permission_grants g WHERE g.collection='permission_grants')"
            ):
                staged.add_approval_request(_deserialize_approval(json.loads(payload)))
            staged.add_approval_request(approval)
            suspended_table = _SQLITE_RUNTIME_TABLES["suspended_turns"]
            saved_row = conn.execute(f"SELECT payload FROM {suspended_table} WHERE collection=? AND item_key=?",
                                     ("suspended_turns", identity)).fetchone()
            saved = _saved_suspended_turn(path, saved_row)
            local_turn = store.get_suspended_turn(identity)
            if can_decide and saved is None and local_turn is not None:
                # Deserializing gives the staged graph a detached resume token.
                staged.add_suspended_turn(_deserialize_suspended_turn(
                    json.loads(json.dumps(_serialize_suspended_turn(local_turn)))))
            elif saved is not None:
                staged.add_suspended_turn(_saved_suspended_turn(path, saved_row))

            if can_decide:
                if approval.status is ApprovalStatus.DENIED:
                    staged.add_approval_request(replace(approval, status=ApprovalStatus.PENDING,
                        decided_by=None, decided_at=None, decision_reason=None))
                updated = decide(staged)
                changed = updated.status is not ApprovalStatus.PENDING
                if changed:
                    approval = updated
                    rows = {"approval_requests": [_serialize_approval(approval)],
                            "events": [_serialize_event(event) for event in staged.events],
                            "audit_records": [_serialize_audit(record) for record in staged.audit_records]}
                    if (turn := staged.get_suspended_turn(identity)) is not None and turn != saved:
                        rows["suspended_turns"] = [_serialize_suspended_turn(turn)]
                    elif saved_row and turn is None:
                        conn.execute(f"DELETE FROM {suspended_table} WHERE collection=? AND item_key=?",
                                     ("suspended_turns", identity))
                    for collection, serialize, _ in _APPROVAL_DECISION_COLLECTIONS:
                        durable = durable_collections[collection]
                        table = _SQLITE_RUNTIME_TABLES[collection]
                        for key, record in getattr(staged, collection).items():
                            old_key, old_value = durable.get(key, (key, None))
                            if record == old_value:
                                continue
                            if key != old_key:
                                conn.execute(f"DELETE FROM {table} WHERE collection=? AND item_key=?", (collection, old_key))
                            rows.setdefault(collection, []).append(serialize(record))
                    now = datetime.now(UTC).isoformat()
                    if initializing:
                        conn.execute("INSERT INTO runtime_meta (key,value) VALUES ('format_version',?)",
                                     (str(RUNTIME_STORE_FORMAT_VERSION),))
                    for collection, records in rows.items():
                        table = _SQLITE_RUNTIME_TABLES[collection]
                        conn.executemany(
                            f"INSERT OR REPLACE INTO {table} (collection,item_key,payload,updated_at) VALUES (?,?,?,?)",
                            [(collection, _sqlite_collection_item_key(collection, index, record),
                              _encode_sqlite_runtime_payload(collection, path, record), now)
                             for index, record in enumerate(records)],
                        )
        # The policy and continuation are visible before the approved row.
        for collection, _, _ in _APPROVAL_DECISION_COLLECTIONS:
            records = getattr(staged, collection) if changed else {
                key: value for key, (_, value) in durable_collections[collection].items()
            }
            live = getattr(store, collection)
            for key, record in records.items():
                current = live.get(key)
                if collection == "missions":
                    if current is None or _record_checkpoint_time(record) >= _record_checkpoint_time(current):
                        live[key] = record
                else:
                    live[key] = _revocable_record_merge_value(current, record) if current is not None else record
        for other_id in {grant.approval_id for grant in staged.permission_grants.values()} - {identity}:
            if (other := staged.get_approval_request(other_id)) is not None:
                current = store.get_approval_request(other_id)
                store.add_approval_request(_approval_merge_value(current, other) if current is not None else other)
        if changed or approval.status is not ApprovalStatus.PENDING:
            if (turn := staged.get_suspended_turn(identity)) is not None:
                store.add_suspended_turn(turn)
            else:
                store.remove_suspended_turn(identity)
            store.events.extend(staged.events)
            store.audit_records.extend(staged.audit_records)
        store.add_approval_request(approval)
    return approval, changed


def checkpoint_research_budget_decision(
    store: RuntimeStore,
    path: Path,
    approval_id: str,
    decide: Callable[[RuntimeStore], ApprovalRequest],
    *,
    require_continuation: bool,
    timeout_seconds: float = 10,
) -> tuple[ApprovalRequest, SuspendedTurn | None]:
    """Decide a research-only approval against its durable pending row."""
    from nullion.agent_turn_limits import (
        AGENT_TURN_LIMIT_EXTENSION_ACTION, AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND, has_research_budget_checkpoint,
    )

    deadline = perf_counter() + max(0., timeout_seconds)
    retired_turn = None
    staged = RuntimeStore()
    with _runtime_store_file_lock(path, timeout_seconds=max(0., deadline - perf_counter())):
        with sqlite_connection(str(path), timeout=max(0., deadline - perf_counter())) as conn:
            conn.execute("BEGIN IMMEDIATE")
            approval_row = conn.execute("SELECT payload FROM approvals WHERE collection=? AND item_key=?",
                                        ("approval_requests", approval_id)).fetchone()
            if approval_row is None:
                raise KeyError(approval_id)
            approval = _deserialize_approval(json.loads(approval_row[0]))
            if (approval.request_kind != AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND
                    or approval.action != AGENT_TURN_LIMIT_EXTENSION_ACTION
                    or not isinstance((approval.context or {}).get("research_budget"), dict)):
                raise ValueError("This approval has no saved research budget.")
            staged.add_approval_request(approval)
            suspended_table = _SQLITE_RUNTIME_TABLES["suspended_turns"]
            saved_row = conn.execute(f"SELECT payload FROM {suspended_table} WHERE collection=? AND item_key=?",
                                     ("suspended_turns", approval_id)).fetchone()
            saved = _saved_suspended_turn(path, saved_row)
            if saved is not None:
                if saved.conversation_id != approval.requested_by or not has_research_budget_checkpoint(saved):
                    raise ValueError("This research approval has no matching saved request.")
                staged.add_suspended_turn(saved)
            marker = f";approval_id={approval_id};"
            for (payload,) in conn.execute(
                "SELECT payload FROM doctor_actions WHERE collection=? "
                "AND instr(payload, ?) > 0",
                ("doctor_actions", marker),
            ):
                record = json.loads(payload)
                if record.get("recommendation_code") == "research_budget_paused" and marker in (record.get("source_reason") or ""):
                    staged.add_doctor_action(record)
            if approval.status is ApprovalStatus.PENDING:
                if saved is None and require_continuation:
                    raise ValueError("This research approval has no matching saved request.")
                approval = decide(staged)
                current = staged.get_suspended_turn(approval_id)
                rows = {"approval_requests": [_serialize_approval(approval)],
                        "doctor_actions": staged.list_doctor_actions(),
                        "events": [_serialize_event(event) for event in staged.events],
                        "audit_records": [_serialize_audit(record) for record in staged.audit_records]}
                if current is not None:
                    rows["suspended_turns"] = [_serialize_suspended_turn(current)]
                else:
                    conn.execute(f"DELETE FROM {suspended_table} WHERE collection=? AND item_key=?",
                                 ("suspended_turns", approval_id))
                    retired_turn = saved
                now = datetime.now(UTC).isoformat()
                for collection, records in rows.items():
                    table = _SQLITE_RUNTIME_TABLES[collection]
                    conn.executemany(
                        f"INSERT OR REPLACE INTO {table} (collection,item_key,payload,updated_at) VALUES (?,?,?,?)",
                        [(collection, _sqlite_collection_item_key(collection, index, record),
                          _encode_sqlite_runtime_payload(collection, path, record), now)
                         for index, record in enumerate(records)],
                    )
        store.add_approval_request(approval)
        if (current := staged.get_suspended_turn(approval_id)) is not None:
            store.add_suspended_turn(current)
        else:
            store.remove_suspended_turn(approval_id)
        actions = {record["action_id"]: record for record in staged.list_doctor_actions()}
        store.doctor_actions[:] = [actions.pop(record["action_id"], record) for record in store.doctor_actions]
        store.doctor_actions.extend(actions.values())
        store.events.extend(staged.events)
        store.audit_records.extend(staged.audit_records)
    return approval, retired_turn


@contextmanager
def _scoped_runtime_write(target: Path):
    """Serialize the small read/modify/write transaction across local chat surfaces."""
    target.parent.mkdir(parents=True, exist_ok=True)
    with _runtime_store_file_lock(target), sqlite_connection(str(target), timeout=2) as conn:
        conn.executescript(_sqlite_runtime_ddl())
        conn.execute("BEGIN IMMEDIATE")
        initialized = conn.execute("INSERT OR IGNORE INTO runtime_meta (key,value) VALUES (?,?)",
                                   ("format_version", str(RUNTIME_STORE_FORMAT_VERSION))).rowcount
        yield conn, bool(initialized)


_SKILL_COLLECTIONS = (
    ("builder_proposals", _serialize_builder_proposal_record, _deserialize_builder_proposal_record),
    ("skills", _serialize_skill, _deserialize_skill),
)


def commit_skill_mutation(store: RuntimeStore, path: Path, mutate: Callable):
    """Decide against durable proposals and skills. Publish only after the paired audit commits."""
    from copy import deepcopy

    target = path.expanduser().resolve()
    staged = RuntimeStore()
    original = {}
    local = {name: getattr(store, name).copy() for name, _, _ in _SKILL_COLLECTIONS}
    versions = {key: _skill_version(value) for key, value in local["skills"].items()}
    with _scoped_runtime_write(target) as (conn, initializing):
        for name, serialize, deserialize in _SKILL_COLLECTIONS:
            table = _SQLITE_RUNTIME_TABLES[name]
            records = getattr(staged, name)
            saved = original[name] = {}
            for key, raw in conn.execute(f"SELECT item_key,payload FROM {table} WHERE collection=?", (name,)):
                payload = _decode_sqlite_runtime_payload(name, target, raw)
                records[key] = deserialize(payload)
                saved[key] = payload
            # A stale runtime must never resurrect a skill that has been removed.
            if initializing:
                for key, value in local[name].items():
                    records.setdefault(key, deepcopy(value))

        result = mutate(staged)
        now = datetime.now(UTC).isoformat()
        for name, serialize, _ in _SKILL_COLLECTIONS:
            table = _SQLITE_RUNTIME_TABLES[name]
            changes = []
            for key, value in getattr(staged, name).items():
                payload = serialize(value)
                if payload != original[name].get(key):
                    changes.append((name, key, _encode_sqlite_runtime_payload(name, target, payload), now))
            if changes:
                conn.executemany(
                    f"INSERT INTO {table} (collection,item_key,payload,updated_at) VALUES (?,?,?,?) "
                    "ON CONFLICT(collection,item_key) DO UPDATE SET payload=excluded.payload, updated_at=excluded.updated_at",
                    changes,
                )
        _write_runtime_event_rows(conn, *_encode_runtime_event_rows(target, staged.events, staged.audit_records, now))

    # Other runtime actions can publish local mutations during the transaction.
    # Preserve them for their own checkpoint, including completed installations.
    for name, _, _ in _SKILL_COLLECTIONS:
        records = getattr(store, name)
        baseline = local[name]
        updated = getattr(staged, name)
        for key in updated.keys() | baseline.keys():
            value = records.get(key)
            if value is not baseline.get(key):
                continue
            if name == "skills" and value is not None and _skill_version(value) != versions[key]:
                continue
            if key in updated:
                if value is not None and name == "builder_proposals":
                    records[key] = _builder_proposal_merge_value(value, updated[key])
                elif value is None or _skill_version(updated[key]) >= _skill_version(value):
                    records[key] = updated[key]
            else:
                records.pop(key, None)
    store.events.extend(staged.events)
    store.audit_records.extend(staged.audit_records)
    return result


def _encode_runtime_event_rows(target, events, audit_records, now):
    rows = [("events", event.event_id,
             _encode_sqlite_runtime_payload("events", target, _serialize_event(event)), now)
            for event in events]
    audit_rows = [("audit_records", record.record_id,
                   _encode_sqlite_runtime_payload("audit_records", target, _serialize_audit(record)), now)
                  for record in audit_records]
    return rows, audit_rows


def _write_runtime_event_rows(conn, rows, audit_rows):
    for table, batch in (("runtime_events", rows), ("runtime_audit_records", audit_rows)):
        if batch:
            conn.executemany(
                f"INSERT OR REPLACE INTO {table} (collection,item_key,payload,updated_at) "
                f"SELECT ?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM {table} "
                "WHERE collection=? AND item_key=? AND payload IS ?)",
                [(collection, key, payload, updated_at, collection, key, payload)
                 for collection, key, payload, updated_at in batch],
            )


def checkpoint_runtime_events(store: RuntimeStore, path: str | Path, events: Iterable[Event],
                              *, audit_records: Iterable[AuditRecord] = (), timeout_seconds: float = 0.1) -> Path:
    """Persist exact audit events without serializing unrelated runtime state."""
    target = Path(path)
    if not _is_sqlite_runtime_path(target):
        return save_runtime_store(store, target, merge_existing=True)
    deadline = perf_counter() + max(0.0, timeout_seconds)
    rows, audit_rows = _encode_runtime_event_rows(target, events, audit_records, datetime.now(UTC).isoformat())
    if not rows and not audit_rows:
        return target
    target.parent.mkdir(parents=True, exist_ok=True)
    with _runtime_store_file_lock(target, timeout_seconds=max(0.0, deadline-perf_counter())), \
            sqlite_connection(str(target), timeout=max(0.0, deadline-perf_counter())) as conn:
        conn.executescript(_sqlite_runtime_ddl())
        conn.execute("BEGIN IMMEDIATE")
        _write_runtime_event_rows(conn, rows, audit_rows)
        conn.commit()
    return target


def _check_conversation_event_transition(expected, latest, *, allow_pending_previous):
    if latest is not None and latest.get("event_id") == expected["event_id"]:
        return
    # A locally acknowledged predecessor can still be waiting for its optional
    # receipt write. The transition may include that predecessor in its own
    # transaction, provided no newer state or reset is already durable.
    if allow_pending_previous and (
        latest is None or str(latest.get("created_at") or "") < str(expected["created_at"])
    ):
        return
    raise ConversationEventConflict


def _check_conversation_source(expected, latest):
    """Another process may have reset or stopped the chat since. A request that began later changes nothing here."""
    if latest is not None and str(latest.get("created_at") or "") >= str(expected["created_at"]):
        raise ConversationEventConflict


def checkpoint_runtime_conversation_events(
    store: RuntimeStore,
    path: str | Path,
    *,
    limit: int = 128,
    timeout_seconds: float = 10,
    conversation_id: str | None = None,
    conversation_events: Iterable[dict[str, object]] | None = None,
    expected_previous: dict[str, object] | None = None,
    allow_pending_previous: bool = False,
    expected_source: dict[str, object] | None = None,
    new_event_only: bool = False,
    events: Iterable[Event] = (),
    audit_records: Iterable[AuditRecord] = (),
) -> Path:
    target = Path(path)
    started_at = perf_counter()
    deadline = started_at + max(0.0, timeout_seconds)
    target.parent.mkdir(parents=True, exist_ok=True)
    rows = (list(conversation_events) if conversation_events is not None else
        store.list_recent_conversation_events(conversation_id, limit=limit)
        if limit > 0 else store.list_conversation_events(conversation_id))
    if expected_previous is not None:
        if (len(rows) != 1 or not expected_previous.get("event_id")
                or any(rows[0].get(key) != expected_previous.get(key)
                       for key in ("conversation_id", "event_type"))):
            raise ValueError("A conditional checkpoint requires one transition in the same event stream")
        if allow_pending_previous:
            rows.insert(0, expected_previous)
    if not _is_sqlite_runtime_path(target):
        if expected_previous is None and expected_source is None and not new_event_only:
            return save_runtime_store(store, target, merge_existing=True)
        with _runtime_store_file_lock(target, timeout_seconds=timeout_seconds):
            durable = load_runtime_store(target)
            conversation = str(rows[-1]["conversation_id"])
            controls = ("conversation.session_reset", "conversation.session_stopped")
            if expected_previous is not None:
                events = [event for event in durable.list_conversation_events(conversation, event_types=(
                    str(expected_previous["event_type"]), *controls))
                    if event["event_type"] in controls or event.get("offer_id") == expected_previous.get("offer_id")]
                _check_conversation_event_transition(expected_previous, events[-1] if events else None,
                    allow_pending_previous=allow_pending_previous)
            if expected_source is not None:
                events = durable.list_conversation_events(conversation, event_types=controls)
                _check_conversation_source(expected_source, events[-1] if events else None)
            if new_event_only and any(row.get("event_id") == rows[-1]["event_id"]
                                      for row in durable.list_conversation_events(conversation,
                                          event_types=(str(rows[-1]["event_type"]),))):
                raise ConversationEventConflict
            for row in rows:
                durable.add_conversation_event(row)
            return save_runtime_store(durable, target, merge_existing=True)
    now = datetime.now(UTC).isoformat()
    event_rows, audit_rows = _encode_runtime_event_rows(target, events, audit_records, now)
    encoded_rows = [
        (
            "conversation_events",
            _sqlite_collection_item_key("conversation_events", index, row),
            _encode_sqlite_runtime_payload("conversation_events", target, row),
            now,
        )
        for index, row in enumerate(rows)
    ]
    with _runtime_store_file_lock(target, timeout_seconds=max(0.0, deadline - perf_counter())), \
            sqlite_connection(str(target), timeout=max(0.0, deadline - perf_counter())) as conn:
        conn.execute("PRAGMA journal_mode=DELETE")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.executescript(_sqlite_runtime_ddl())
        conn.execute("BEGIN IMMEDIATE")
        if expected_previous is not None:
            scope, event_type = (expected_previous["conversation_id"], expected_previous["event_type"])
            predecessor = conn.execute(
                """SELECT payload FROM conversation_events WHERE collection = 'conversation_events'
                    AND json_extract(payload, '$.conversation_id') = ?
                    AND (json_extract(payload, '$.event_type') IN (
                            'conversation.session_reset', 'conversation.session_stopped')
                        OR json_extract(payload, '$.event_type') = ? AND json_extract(payload, '$.offer_id') IS ?)
                    ORDER BY json_extract(payload, '$.created_at') DESC, rowid DESC LIMIT 1""",
                (scope, event_type, expected_previous.get("offer_id")),
            ).fetchone()
            _check_conversation_event_transition(expected_previous,
                json.loads(predecessor[0]) if predecessor else None,
                allow_pending_previous=allow_pending_previous)

        if expected_source is not None:
            source_conversation = rows[-1]["conversation_id"]
            latest_source = conn.execute(
                """SELECT payload FROM conversation_events WHERE collection = 'conversation_events'
                    AND json_extract(payload, '$.conversation_id') = ?
                    AND json_extract(payload, '$.event_type') IN (
                        'conversation.session_reset', 'conversation.session_stopped')
                    ORDER BY json_extract(payload, '$.created_at') DESC, rowid DESC LIMIT 1""",
                (source_conversation,),
            ).fetchone()
            _check_conversation_source(expected_source, json.loads(latest_source[0]) if latest_source else None)
        if new_event_only and conn.execute(
                "SELECT 1 FROM conversation_events WHERE collection = 'conversation_events' AND item_key = ?",
                (rows[-1]["event_id"],)).fetchone():
            raise ConversationEventConflict
        _write_runtime_event_rows(conn, event_rows, audit_rows)
        conn.execute(
            "INSERT OR REPLACE INTO runtime_meta (key, value) VALUES (?, ?)",
            ("format_version", str(RUNTIME_STORE_FORMAT_VERSION)),
        )
        changed_event_keys = set()
        written_tasks, written_current = set(), {}
        if encoded_rows:
            existing_rows = {
                str(item_key): str(row_payload)
                for item_key, row_payload in conn.execute(
                    "SELECT item_key, payload FROM conversation_events WHERE collection = ? "
                    "AND item_key IN (" + ",".join("?" for _ in encoded_rows) + ")",
                    ("conversation_events", *(row[1] for row in encoded_rows)),
                )
            }
            changed_rows = [
                (collection, item_key, row_payload, updated_at)
                for collection, item_key, row_payload, updated_at in encoded_rows
                if not same_chat_row(target, existing_rows.get(item_key), row_payload)
            ]
            if changed_rows:
                changed_event_keys = {row[1] for row in changed_rows}
                conn.executemany(
                    """INSERT OR REPLACE INTO conversation_events
                        (collection, item_key, payload, updated_at)
                        VALUES (?, ?, ?, ?)""",
                    changed_rows,
                )
        if conversation_id:
            receipt_turn_ids = tuple(dict.fromkeys(
                row["turn_id"] for index, row in enumerate(rows)
                if row.get("conversation_id") == conversation_id and row.get("event_type") == "conversation.chat_turn"
                and isinstance(row.get("turn_id"), str)
                and _sqlite_collection_item_key("conversation_events", index, row) in changed_event_keys
            ))
            for collection, payload in _conversation_checkpoint_state_rows(
                store, conversation_id, conn, target, receipt_turn_ids,
            ):
                identity = _sqlite_collection_item_key(collection, 0, payload)
                encoded = _encode_sqlite_runtime_payload(collection, target, payload)
                table = _SQLITE_RUNTIME_TABLES[collection]
                previous = conn.execute(f"SELECT payload FROM {table} WHERE collection=? AND item_key=?",
                                        (collection, identity)).fetchone()
                if previous is None or not same_chat_row(target, previous[0], encoded):
                    conn.execute(f"INSERT OR REPLACE INTO {table} (collection,item_key,payload,updated_at) VALUES (?,?,?,?)",
                                 (collection, identity, encoded, now))
                if collection == "task_frames":
                    written_tasks.add(payload["frame_id"])
                elif collection == "active_task_frames":
                    written_current[conversation_id] = payload["frame_id"]
            if store.active_task_frames.get(conversation_id) is None:
                resets = [row for row in rows if row.get("event_type") in {"conversation.session_reset", "conversation.session_stopped"}
                          and row.get("conversation_id") == conversation_id and row.get("created_at")]
                if resets:
                    reset_at = max(_parse_dt(row["created_at"]) for row in resets)
                    table = _SQLITE_RUNTIME_TABLES["active_task_frames"]
                    prior = conn.execute(f"SELECT payload FROM {table} WHERE collection=? AND item_key=?",
                        ("active_task_frames", conversation_id)).fetchone()
                    frame_id = json.loads(prior[0]).get("frame_id") if prior else None
                    frame = conn.execute(f"SELECT payload FROM {_SQLITE_RUNTIME_TABLES['task_frames']} WHERE collection=? "
                        "AND json_extract(payload, '$.frame_id')=? ORDER BY json_extract(payload, '$.updated_at') DESC LIMIT 1",
                        ("task_frames", frame_id)).fetchone() if frame_id else None
                    # A late reset writer must not remove a newer active frame.
                    updated_at = _parse_dt(json.loads(frame[0]).get("updated_at")) if frame else None
                    if not frame or (updated_at is not None and updated_at <= reset_at):
                        conn.execute(f"DELETE FROM {table} WHERE collection=? AND item_key=?",
                                     ("active_task_frames", conversation_id))
                        written_current[conversation_id] = None
    known, known_current = _saved_tasks(store, target)
    known.update(written_tasks)
    known_current.update(written_current)
    _log_runtime_sqlite_timing("conversation-event-save", started_at, target, records=len(rows))
    return target


def _load_runtime_store_sqlite_payload(
    path: str | Path,
    collections: tuple[str, ...],
    *,
    timing_operation: str,
    matching_history: Mapping[str, Mapping[str, str]] | None = None,
    saved_history: dict[str, SavedHistory] | None = None,
) -> dict[str, object]:
    source = Path(path)
    started_at = perf_counter()
    payload: dict[str, object] = {
        "format_version": RUNTIME_STORE_FORMAT_VERSION,
        **{key: [] for key in _RUNTIME_STORE_COLLECTION_KEYS},
    }
    with sqlite_connection(str(source), timeout=10) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        conn.executescript(_sqlite_runtime_ddl())
        version_row = conn.execute(
            "SELECT value FROM runtime_meta WHERE key = ?",
            ("format_version",),
        ).fetchone()
        if version_row is not None:
            payload["format_version"] = int(version_row["value"])
        for collection in collections:
            table_name = _SQLITE_RUNTIME_TABLES[collection]
            known_content = matching_history.get(collection, {}) if matching_history else {}
            condition, values = loaded_rows(collection, table_name)
            by_time = collection == "conversation_events"
            created_at = ", json_extract(payload, '$.created_at') AS created_at" if by_time else ""
            # Rows that another process adds from here on belong to the next save, not to this list.
            saved = (_measure_history(conn, collection, 0, None)
                     if saved_history is not None and collection in _SQLITE_HISTORY_COLLECTIONS else None)
            if saved is not None:
                condition, values = f"rowid <= ? AND {condition}", (saved.last_rowid, *values)
            rows = conn.execute(
                f"SELECT rowid, item_key, payload{created_at} FROM {table_name} WHERE collection = ? AND {condition} ORDER BY rowid",
                (collection, *values),
            ).fetchall()
            if by_time:
                # SQLite would first write all rows to a temporary file. Rows of the same time keep their order.
                rows.sort(key=lambda row: str(row["created_at"] or ""))
            decoded_rows: list[dict[str, object]] = []
            memory_cipher = None
            unreadable = 0
            for row in rows:
                try:
                    raw_payload = str(row["payload"])
                    # Keys may be reused for revisions to a single record.
                    # Only the exact SQLite payload can bypass hydration.
                    if same_chat_row(source, raw_payload, known_content.get(row["item_key"])):
                        continue
                    raw_payload = decrypt_chat_row(source, raw_payload)
                    if (collection in _ENCRYPTED_SQLITE_COLLECTIONS and memory_cipher is None
                            and raw_payload.startswith(_ENCRYPTED_RUNTIME_MEMORY_PREFIX)):
                        memory_cipher = _runtime_memory_cipher_for(source)
                    decoded = _decode_sqlite_runtime_payload(collection, source, raw_payload, memory_cipher)
                    _validate_sqlite_runtime_row(collection, decoded)
                    decoded_rows.append(decoded)
                except UnreadableChatRow:
                    unreadable += 1
                except KeyStorageError:
                    raise  # The rows are fine. Without their key, nothing may be moved or saved.
                except Exception as exc:
                    _quarantine_sqlite_runtime_row(
                        conn,
                        checkpoint_path=source,
                        table_name=table_name,
                        rowid=int(row["rowid"]),
                        collection=collection,
                        item_key=str(row["item_key"]),
                        payload=str(row["payload"]),
                        reason=str(exc) or exc.__class__.__name__,
                    )
            if unreadable:
                logger.warning("%d saved %s rows were left in place, because the saved key does not open them", unreadable, collection)
            payload[collection] = decoded_rows
            if saved is not None and len(rows) == len(decoded_rows):
                saved_history[collection] = saved._replace(position=len(rows))
    record_count = sum(
        len(rows) if isinstance(rows, list) else 0
        for rows in payload.values()
    )
    _log_runtime_sqlite_timing(timing_operation, started_at, source, records=record_count)
    return payload


def _load_runtime_store_sqlite(path: str | Path) -> RuntimeStore:
    saved: dict[str, SavedHistory] = {}
    payload = _load_runtime_store_sqlite_payload(
        path,
        _RUNTIME_STORE_COLLECTION_KEYS,
        timing_operation="load",
        saved_history=saved,
    )
    store = _runtime_store_from_payload(payload)
    if len(saved) == len(_SQLITE_HISTORY_COLLECTIONS) and all(
            len(getattr(store, name)) == mark.position for name, mark in saved.items()):
        store._saved_history = (str(Path(path).resolve()), {
            name: mark._replace(last_item=getattr(store, name)[-1] if mark.position else None)
            for name, mark in saved.items()})
    _remember_doctor_actions(store, Path(path), (row["action_id"] for row in store.doctor_actions))
    _remember_saved_tasks(store, Path(path), store.task_frames, store.active_task_frames)
    store._memory_checkpoint_path = Path(path)
    return store


def _load_runtime_store_sqlite_collections(
    path: str | Path,
    collections: tuple[str, ...],
    *,
    matching_history: Mapping[str, Mapping[str, str]] | None = None,
) -> RuntimeStore:
    payload = _load_runtime_store_sqlite_payload(
        path,
        collections,
        timing_operation="load-merge",
        matching_history=matching_history,
    )
    store = _runtime_store_from_payload(payload)
    if {"task_frames", "active_task_frames"} <= set(collections):
        _remember_saved_tasks(store, Path(path), store.task_frames, store.active_task_frames)
    return store



def build_runtime_store_payload(store: RuntimeStore, *, history: bool = True) -> dict[str, object]:
    now = datetime.now(UTC)
    return {
        "format_version": RUNTIME_STORE_FORMAT_VERSION,
        "capsules": [_serialize_capsule(c) for c in store.capsules.values()],
        **({"events": [_serialize_event(e) for e in store.list_events()],
            "audit_records": [_serialize_audit(r) for r in store.list_audit_records()],
            "conversation_events": store.list_conversation_events()} if history else {}),
        "progress_updates": [_serialize_progress(p) for p in store.list_progress_updates()],
        "scheduled_tasks": [_serialize_scheduled_task(t) for t in store.list_scheduled_tasks()],
        "reminders": [_serialize_reminder(r) for r in store.list_reminders()],
        "suspended_turns": [_serialize_suspended_turn(turn) for turn in store.list_suspended_turns()],
        "doctor_signals": [_serialize_signal(r) for r in store.list_doctor_signals()],
        "sentinel_signals": [_serialize_signal(s) for s in store.list_sentinel_signals()],
        "sentinel_escalations": [_serialize_escalation(e) for e in store.list_sentinel_escalations()],
        "approval_requests": [_serialize_approval(approval) for approval in store.list_approval_requests()],
        "permission_grants": [_serialize_permission_grant(g) for g in store.list_permission_grants()],
        "boundary_permits": [_serialize_boundary_permit(permit) for permit in store.list_boundary_permits()],
        "boundary_policy_rules": [_serialize_boundary_policy_rule(rule) for rule in store.list_boundary_policy_rules()],
        "doctor_recommendations": store.list_doctor_recommendations(),
        "doctor_actions": store.list_doctor_actions(),
        "mini_agent_runs": [_serialize_mini_agent_run(r) for r in store.list_mini_agent_runs()],
        "missions": [_serialize_mission(mission) for mission in store.list_missions()],
        "builder_proposals": [_serialize_builder_proposal_record(r) for r in store.list_builder_proposals()],
        "builder_route_observations": store.list_builder_route_observations(),
        "skills": [_serialize_skill(skill) for skill in store.skills.values()],
        "user_facts": [_serialize_user_memory_entry(entry) for entry in store.user_facts.values()
                       if not memory_has_expired(entry, now)],
        "preferences": [_serialize_user_memory_entry(entry) for entry in store.preferences.values()],
        "environment_facts": [_serialize_user_memory_entry(entry) for entry in store.environment_facts.values()
                              if not memory_has_expired(entry, now)],
        "skill_execution_plans": [
            _serialize_skill_execution_plan(capsule_id, plan)
            for capsule_id, plan in store.list_skill_execution_plans().items()
        ],
        "task_frames": [
            _serialize_task_frame(frame)
            for frame in store.task_frames.values()
        ],
        "active_task_frames": [
            _serialize_active_task_frame(conversation_id, frame_id)
            for conversation_id, frame_id in store.active_task_frames.items()
        ],
        "conversation_turns": [
            _serialize_conversation_turn(turn)
            for turn in store.conversation_turns.values()
        ],
        "conversation_branches": [
            _serialize_conversation_branch(branch)
            for branch in store.conversation_branches.values()
        ],
        "conversation_heads": [
            _serialize_conversation_head(conversation_id, head)
            for conversation_id, head in store.conversation_heads.items()
        ],
        "conversation_commits": [
            _serialize_conversation_commit(conversation_id, keys)
            for conversation_id, keys in store.conversation_commits.items()
        ],
        "conversation_ingress_ids": [
            _serialize_conversation_ingress_ids(conversation_id, ingress_ids)
            for conversation_id, ingress_ids in store.conversation_ingress_ids.items()
        ],
    }



def render_runtime_store_payload_json(store: RuntimeStore) -> str:
    return json.dumps(build_runtime_store_payload(store), indent=2, sort_keys=True)


def runtime_store_payload_fingerprint(payload: dict[str, object]) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def runtime_checkpoint_fingerprint(store: RuntimeStore, payload: dict[str, object]) -> str:
    """Tell whether anything changed since the last save, without encoding the saved history again."""
    if payload.keys() >= set(_SQLITE_HISTORY_COLLECTIONS):
        return runtime_store_payload_fingerprint(payload)
    history = {}
    for name in _SQLITE_HISTORY_COLLECTIONS:
        items = getattr(store, name)
        serialize = {"events": _serialize_event, "audit_records": _serialize_audit}.get(name, dict)
        history[name] = [len(items), [serialize(item) for item in items[-_HISTORY_RECHECK_ROWS:]]]
    return runtime_store_payload_fingerprint({**payload, "history": history})


def save_runtime_store(
    store: RuntimeStore,
    path: str | Path,
    *,
    merge_existing: bool = True,
    payload: dict[str, object] | None = None,
) -> Path:
    target = Path(path)
    if _is_sqlite_runtime_path(target):
        with _runtime_store_file_lock(target):
            try:
                return _save_runtime_store_sqlite(store, target, merge_existing=merge_existing, payload=payload)
            except sqlite3.DatabaseError as exc:
                error_text = str(exc).lower()
                if (
                    "malformed" not in error_text
                    and "database disk image" not in error_text
                    and "file is not a database" not in error_text
                ):
                    raise
                with runtime_store_replacement_lock(target):
                    auxiliary_source: Path | None = None
                    if target.exists():
                        database = target.resolve()
                        backup = target.with_name(
                            f"{target.name}.corrupt-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}"
                        )
                        shutil.move(str(database), str(backup))
                        auxiliary_source = backup
                        logger.error("Runtime SQLite checkpoint was corrupt; moved aside to %s", backup)
                    saved_target = _save_runtime_store_sqlite(store, target, merge_existing=False, payload=payload)
                    restore_sources = [
                        source
                        for source in (auxiliary_source, *_runtime_auxiliary_backup_candidates(target))
                        if source is not None
                    ]
                    restore_sqlite_auxiliary_rows_from_candidates(restore_sources, saved_target)
                    _restore_unloaded_history(restore_sources, saved_target)
                    return saved_target
    with _runtime_store_file_lock(target):
        previous_payload = target.read_text(encoding="utf-8") if target.exists() else None
        merged_previous = False
        if merge_existing and previous_payload is not None:
            try:
                previous_store = _runtime_store_from_payload(json.loads(previous_payload))
                _merge_previous_checkpoint_records(store, previous_store, target)
                _merge_doctor_actions(store, previous_store, frozenset())
                merged_previous = True
            except Exception:
                pass
        payload_json = json.dumps(
            payload if payload is not None and not merged_previous else build_runtime_store_payload(store),
            indent=2,
            sort_keys=True,
        )
        target.parent.mkdir(parents=True, exist_ok=True)
        temp_target = target.with_name(
            f"{target.name}.{os.getpid()}.{threading.get_ident()}.tmp"
        )
        try:
            temp_target.write_text(payload_json, encoding="utf-8")
            if previous_payload is not None:
                _rotate_runtime_store_backups(target)
                _backup_path_for(target, 0).write_text(previous_payload, encoding="utf-8")
            temp_target.replace(target)
        except Exception:
            if temp_target.exists():
                temp_target.unlink()
            raise
    _mark_memory_snapshot_persisted(store, json.loads(payload_json))
    store._memory_checkpoint_path = target
    return target



def _runtime_store_from_payload(payload: dict[str, object]) -> RuntimeStore:
    payload = migrate_runtime_store_payload(payload)
    format_version = int(payload.get("format_version", RUNTIME_STORE_FORMAT_VERSION))
    if format_version not in SUPPORTED_RUNTIME_STORE_FORMAT_VERSIONS:
        raise ValueError(f"Unsupported runtime store format version: {format_version}")

    store = RuntimeStore()
    for capsule in payload.get("capsules", []):
        store.add_capsule(_deserialize_capsule(capsule))
    for event in payload.get("events", []):
        store.add_event(_deserialize_event(event))
    for record in payload.get("audit_records", []):
        store.add_audit_record(_deserialize_audit(record))
    for update in payload.get("progress_updates", []):
        store.add_progress_update(_deserialize_progress(update))
    for task in payload.get("scheduled_tasks", []):
        store.add_scheduled_task(_deserialize_scheduled_task(task))
    for reminder in payload.get("reminders", []):
        store.add_reminder(_deserialize_reminder(reminder))
    for suspended_turn in payload.get("suspended_turns", []):
        store.add_suspended_turn(_deserialize_suspended_turn(suspended_turn))
    for route in payload.get("doctor_signals", []):
        store.add_doctor_signal(_deserialize_signal(route))
    for route in payload.get("sentinel_signals", []):
        store.add_sentinel_signal(_deserialize_signal(route))
    for escalation in payload.get("sentinel_escalations", []):
        store.add_sentinel_escalation(_deserialize_escalation(escalation))
    for approval in payload.get("approval_requests", []):
        store.add_approval_request(_deserialize_approval(approval))
    for grant in payload.get("permission_grants", []):
        store.add_permission_grant(_deserialize_permission_grant(grant))
    for permit in payload.get("boundary_permits", []):
        store.add_boundary_permit(_deserialize_boundary_permit(permit))
    for rule in payload.get("boundary_policy_rules", []):
        store.add_boundary_policy_rule(_deserialize_boundary_policy_rule(rule))
    for recommendation in payload.get("doctor_recommendations", []):
        store.add_doctor_recommendation(recommendation)
    for action in payload.get("doctor_actions", []):
        store.add_doctor_action(action)
    for run in payload.get("mini_agent_runs", []):
        store.add_mini_agent_run(_deserialize_mini_agent_run(run))
    for mission in payload.get("missions", []):
        store.add_mission(_deserialize_mission(dict(mission)))
    for proposal in payload.get("builder_proposals", []):
        record = _deserialize_builder_proposal_record(proposal)
        store.builder_proposals[record.proposal_id] = record
    for observation in payload.get("builder_route_observations", []):
        if isinstance(observation, dict):
            store.add_builder_route_observation(dict(observation))
    for skill in payload.get("skills", []):
        skill_record = _deserialize_skill(skill)
        store.skills[skill_record.skill_id] = skill_record
    for user_memory_entry in payload.get("user_facts", []):
        store.add_user_memory_entry(_deserialize_user_memory_entry(dict(user_memory_entry)))
    for user_memory_entry in payload.get("preferences", []):
        store.add_user_memory_entry(_deserialize_user_memory_entry(dict(user_memory_entry)))
    for user_memory_entry in payload.get("environment_facts", []):
        store.add_user_memory_entry(_deserialize_user_memory_entry(dict(user_memory_entry)))
    for skill_execution_plan in payload.get("skill_execution_plans", []):
        capsule_id, plan = _deserialize_skill_execution_plan(skill_execution_plan)
        store.set_skill_execution_plan(capsule_id, plan)
    for task_frame in payload.get("task_frames", []):
        store.add_task_frame(_deserialize_task_frame(dict(task_frame)))
    for active_task_frame in payload.get("active_task_frames", []):
        conversation_id, frame_id = _deserialize_active_task_frame(dict(active_task_frame))
        store.set_active_task_frame_id(conversation_id, frame_id)
    for turn in payload.get("conversation_turns", []):
        store.add_conversation_turn(_deserialize_conversation_turn(dict(turn)))
    for branch in payload.get("conversation_branches", []):
        store.add_conversation_branch(_deserialize_conversation_branch(dict(branch)))
    for head in payload.get("conversation_heads", []):
        conversation_id, active_branch_id, active_turn_id = _deserialize_conversation_head(dict(head))
        store.set_conversation_head(
            conversation_id,
            active_branch_id=active_branch_id,
            active_turn_id=active_turn_id,
        )
    for commit in payload.get("conversation_commits", []):
        conversation_id, idempotency_keys = _deserialize_conversation_commit(dict(commit))
        for idempotency_key in idempotency_keys:
            store.add_committed_idempotency_key(conversation_id, idempotency_key)
    for ingress_record in payload.get("conversation_ingress_ids", []):
        conversation_id, ingress_ids = _deserialize_conversation_ingress_ids(dict(ingress_record))
        for ingress_id in ingress_ids:
            store.add_conversation_ingress_id(conversation_id, ingress_id)
    # Hydration builds indexes from committed history; it is not new execution.
    # An active cron observer would otherwise retag and persist every historical
    # diagnostic while a checkpoint is loading or validating its own rows.
    from nullion.runtime_store import conversation_event_observer
    with conversation_event_observer(None):
        for conversation_event in payload.get("conversation_events", []):
            store.add_conversation_event(dict(conversation_event))
    _mark_memory_snapshot_persisted(store, payload)
    return store


def load_runtime_store(path: str | Path) -> RuntimeStore:
    source = Path(path)
    if _is_sqlite_runtime_path(source):
        migrate_sqlite_runtime_memory_payloads(source)
        return _load_runtime_store_sqlite(source)
    try:
        payload = json.loads(source.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError("Invalid runtime store JSON") from exc
    return _runtime_store_from_payload(payload)



def list_runtime_store_backups(path: str | Path) -> list[dict[str, object]]:
    checkpoint_path = Path(path)
    backups: list[dict[str, object]] = []
    generation = 0
    while True:
        candidate = checkpoint_path.with_name(
            f"{checkpoint_path.name}.bak" if generation == 0 else f"{checkpoint_path.name}.bak.{generation}"
        )
        if not candidate.exists():
            break
        backups.append(
            _runtime_backup_record(
                checkpoint_path,
                candidate,
                restore_id=str(generation),
                generation=generation,
                kind="backup",
            )
        )
        generation += 1
    for candidate in sorted(
        checkpoint_path.parent.glob(f"{checkpoint_path.name}.corrupt-*"),
        key=lambda item: item.stat().st_mtime if item.exists() else 0,
        reverse=True,
    ):
        backups.append(
            _runtime_backup_record(
                checkpoint_path,
                candidate,
                restore_id=candidate.name.removeprefix(f"{checkpoint_path.name}."),
                generation=None,
                kind="recovered",
            )
        )
    for candidate in sorted(
        checkpoint_path.parent.glob(f"{checkpoint_path.name}.pre-smart-restore-*"),
        key=lambda item: item.stat().st_mtime if item.exists() else 0,
        reverse=True,
    ):
        backups.append(
            _runtime_backup_record(
                checkpoint_path,
                candidate,
                restore_id=candidate.name.removeprefix(f"{checkpoint_path.name}."),
                generation=None,
                kind="manual-snapshot",
            )
        )
    return backups



def get_latest_runtime_restore_metadata(store: RuntimeStore) -> dict[str, object] | None:
    for event in reversed(saved_events(store, "runtime.store_restored")):
        payload = dict(event.payload)
        return {
            "checkpoint_path": payload.get("checkpoint_path"),
            "source": payload.get("source"),
            "generation": payload.get("generation"),
        }
    return None



def restore_runtime_store_backup(path: str | Path, *, generation: int | str = 0) -> Path:
    target = Path(path)
    with _runtime_store_file_lock(target):
        backup_target = _restore_candidate_for_token(target, generation)
        if not backup_target.exists():
            raise FileNotFoundError(backup_target)
        integrity = _sqlite_quick_check(backup_target)
        if integrity not in {None, "ok"}:
            raise ValueError(f"Runtime backup failed integrity check: {backup_target.name} ({integrity})")

        database = target.resolve() if _is_sqlite_runtime_path(target) else target
        temp_target = database.with_name(f"{database.name}.restore.tmp")
        try:
            temp_target.touch(mode=0o600)
            temp_target.write_bytes(backup_target.read_bytes())
            with runtime_store_replacement_lock(target):
                temp_target.replace(database)
        except Exception:
            if temp_target.exists():
                temp_target.unlink()
            raise
    return target


def build_runtime_from_settings(settings: object) -> "PersistentRuntime":
    """Construct a PersistentRuntime from a Settings object.

    Reads ``settings.checkpoint_path`` (falls back to
    ``~/.nullion/runtime.db``) and bootstraps the store.
    """
    from pathlib import Path as _Path
    from nullion.runtime import bootstrap_persistent_runtime

    checkpoint = getattr(settings, "checkpoint_path", None)
    if checkpoint is None:
        checkpoint = _Path.home() / ".nullion" / "runtime.db"
    return bootstrap_persistent_runtime(_Path(checkpoint))


__all__ = [
    "save_runtime_store",
    "load_runtime_store",
    "runtime_store_file_lock",
    "runtime_store_replacement_lock",
    "restore_sqlite_auxiliary_rows",
    "restore_sqlite_auxiliary_rows_from_candidates",
    "migrate_runtime_store_payload",
    "migrate_sqlite_runtime_memory_payloads",
    "list_runtime_store_backups",
    "get_latest_runtime_restore_metadata",
    "restore_runtime_store_backup",
    "build_runtime_from_settings",
]
