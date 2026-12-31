"""In-memory runtime store for Project Nullion."""

from collections.abc import Callable, Iterable
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import UTC, datetime
import logging
from pathlib import Path
from typing import Any
from contextlib import contextmanager
from contextvars import ContextVar
from threading import Lock, RLock

logger = logging.getLogger(__name__)

_SUSPENSIONS = RLock()
# Turns add conversation events while a save indexes rows of another process.
_CONVERSATION_INDEX = RLock()

_REQUEST_RECORDS = ContextVar("request_runtime_records", default=None)


@contextmanager
def observe_runtime_records(store):
    """Collect the current request's events without rescanning shared history."""
    token = _REQUEST_RECORDS.set((store, [], []))
    try:
        yield
    finally:
        _REQUEST_RECORDS.reset(token)


def request_runtime_records(store):
    current = _REQUEST_RECORDS.get()
    if current is None or current[0] is not store:
        return (), ()
    return current[1], current[2]


_RECORD_SAVER = ContextVar("runtime_record_saver", default=None)


class _RecordSaver:
    """Pass on each audit record at once, together with the events recorded just before it."""

    def __init__(self, current_store, save):
        self._current_store, self._save, self._lock, self._events = current_store, save, Lock(), []

    def add_event(self, store, event):
        # A change that is still being committed works on a temporary store. Its own
        # transaction writes those records, or drops them together with the change.
        if store is self._current_store():
            with self._lock:
                self._events.append(event)

    def add_audit_record(self, store, record):
        if store is self._current_store():
            self.flush((record,))

    def flush(self, records=()):
        with self._lock:
            events, self._events = tuple(self._events), []
        if not events and not records:
            return
        try:
            self._save(events, records)
        except Exception:
            # The step itself may have finished. Its result matters more than this copy of its record.
            logger.warning("Could not save the records of a running task", exc_info=True)


@contextmanager
def save_records_at_once(current_store, save):
    """Save the records this execution adds to the current store while it still runs.

    A chat saves its own records when it ends. A scheduled task runs for minutes, and a
    restart in between would lose the only trace of the actions it already took. An action
    is normally on record before it runs. While the database is busy its record is queued
    and the action goes on, so only a stop within that short time loses it.
    """
    saver = _RecordSaver(current_store, save)
    token = _RECORD_SAVER.set(saver)
    try:
        yield
    finally:
        _RECORD_SAVER.reset(token)
        saver.flush()


_CONVERSATION_EVENT_OBSERVER = ContextVar("conversation_event_observer", default=None)


@contextmanager
def conversation_event_observer(observer):
    """Observe this execution's events without attaching to a shared store."""
    token = _CONVERSATION_EVENT_OBSERVER.set(observer)
    try:
        yield
    finally:
        _CONVERSATION_EVENT_OBSERVER.reset(token)

from nullion.approvals import ApprovalRequest, BoundaryPermit, PermissionGrant
from nullion.audit import AuditRecord
from nullion.builder import BuilderProposalRecord
from nullion.doctor_actions import DoctorAction
from nullion.events import Event
from nullion.intent import IntentCapsule
from nullion.mini_agent_runs import MiniAgentRun
from nullion.memory import UserMemoryEntry, UserMemoryKind
from nullion.missions import MissionRecord
from nullion.policy import BoundaryPolicyRule
from nullion.progress import ProgressUpdate
from nullion.reminders import ReminderRecord
from nullion.scheduler import ScheduledTask
from nullion.sentinel_escalations import SentinelEscalationArtifact
from nullion.signals import SignalRoute
from nullion.skill_planner import SkillExecutionPlan
from nullion.skills import SkillRecord
from nullion.task_frames import TaskFrame
from nullion.suspended_turns import SuspendedTurn

try:
    from nullion.conversation_runtime import ConversationBranch, ConversationTurn
except ImportError:  # pragma: no cover - removed when conversation_runtime module lands
    @dataclass(slots=True)
    class ConversationBranch:
        branch_id: str
        conversation_id: str
        status: Any
        created_from_turn_id: str
        superseded_by_branch_id: str | None = None
        cancelled_at: datetime | None = None

    @dataclass(slots=True)
    class ConversationTurn:
        turn_id: str
        conversation_id: str
        branch_id: str
        parent_turn_id: str | None
        disposition: Any
        user_message: str
        status: str
        created_at: datetime
        disposition_reason: str | None = None
        started_snapshot_summary: str | None = None
        cancellation_token: str | None = None


_CONVERSATION_SESSION_SETTING_FIELDS = frozenset({
    "activity_trace_enabled",
    "chat_streaming_enabled",
    "thinking_display_enabled",
    "performance_display_enabled",
})


def _require_string_field(record: dict[str, Any], key: str) -> str:
    value = record.get(key)
    if not isinstance(value, str):
        raise TypeError(f"doctor action field '{key}' must be str")
    return value


def _require_optional_string_field(record: dict[str, Any], key: str) -> str | None:
    value = record.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f"doctor action field '{key}' must be str or None")
    return value


def _normalize_doctor_action_record(action: dict[str, Any]) -> dict[str, Any]:
    normalized = {
        "action_id": _require_string_field(action, "action_id"),
        "owner": _require_string_field(action, "owner"),
        "status": _require_string_field(action, "status"),
        "action_type": _require_string_field(action, "action_type"),
        "recommendation_code": _require_string_field(action, "recommendation_code"),
        "summary": _require_string_field(action, "summary"),
        "severity": _require_string_field(action, "severity"),
        "reason": _require_optional_string_field(action, "reason"),
        "error": _require_optional_string_field(action, "error"),
    }
    if "source_reason" in action:
        normalized["source_reason"] = _require_optional_string_field(action, "source_reason")
    if "created_at" in action:
        normalized["created_at"] = _require_optional_string_field(action, "created_at")
    if "updated_at" in action:
        normalized["updated_at"] = _require_optional_string_field(action, "updated_at")
    if isinstance(action.get("details"), dict):
        normalized["details"] = dict(action["details"])
    if action.get("announced_at"):
        normalized["announced_at"] = _require_optional_string_field(action, "announced_at")
    return normalized



def _doctor_action_record_from_object(
    action: DoctorAction,
    *,
    action_type: str,
) -> dict[str, Any]:
    return _normalize_doctor_action_record(
        {
            "action_id": action.action_id,
            "owner": action.owner,
            "status": action.status,
            "action_type": action_type,
            "recommendation_code": action.recommendation_code,
            "summary": action.summary,
            "severity": action.severity,
            "source_reason": action.source_reason,
            "reason": action.reason,
            "error": action.error,
        }
    )



def _doctor_action_object_from_record(record: dict[str, Any]) -> tuple[DoctorAction, str]:
    normalized = _normalize_doctor_action_record(record)
    action = DoctorAction(
        action_id=normalized["action_id"],
        recommendation_code=normalized["recommendation_code"],
        status=normalized["status"],
        summary=normalized["summary"],
        severity=normalized["severity"],
        owner=normalized["owner"],
        source_reason=normalized.get("source_reason"),
        reason=normalized.get("reason"),
        error=normalized.get("error"),
    )
    return action, normalized["action_type"]


def _normalize_conversation_event_record(event: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(event, dict):
        raise TypeError("conversation event must be a dict")
    conversation_id = event.get("conversation_id")
    if not isinstance(conversation_id, str):
        raise TypeError("conversation event field 'conversation_id' must be str")
    event_type = event.get("event_type")
    if not isinstance(event_type, str):
        raise TypeError("conversation event field 'event_type' must be str")
    normalized = deepcopy(event)
    normalized["conversation_id"] = conversation_id
    normalized["event_type"] = event_type
    return normalized


@dataclass(slots=True)
class RuntimeStore:
    capsules: dict[str, IntentCapsule] = field(default_factory=dict)
    events: list[Event] = field(default_factory=list)
    audit_records: list[AuditRecord] = field(default_factory=list)
    progress_updates: list[ProgressUpdate] = field(default_factory=list)
    scheduled_tasks: dict[str, ScheduledTask] = field(default_factory=dict)
    reminders: dict[str, ReminderRecord] = field(default_factory=dict)
    suspended_turns: dict[str, SuspendedTurn] = field(default_factory=dict)
    approval_resume_claims: set[str] = field(default_factory=set, repr=False)
    # Allowed requests that run in this process now. Never saved.
    approval_resumes_running: dict[str, object] = field(default_factory=dict, repr=False)
    # Paused requests that ended in this process, so that a merge with the saved rows does not bring them back.
    suspended_turns_ended: set[str] = field(default_factory=set, repr=False)
    # Cards of a request that is being changed in this process now. Never saved.
    approvals_being_changed: dict[str, object] = field(default_factory=dict, repr=False)
    doctor_signals: list[SignalRoute] = field(default_factory=list)
    sentinel_signals: list[SignalRoute] = field(default_factory=list)
    sentinel_escalations: list[SentinelEscalationArtifact] = field(default_factory=list)
    approval_requests: dict[str, ApprovalRequest] = field(default_factory=dict)
    permission_grants: dict[str, PermissionGrant] = field(default_factory=dict)
    boundary_permits: dict[str, BoundaryPermit] = field(default_factory=dict)
    boundary_policy_rules: dict[str, BoundaryPolicyRule] = field(default_factory=dict)
    doctor_recommendations: list[dict[str, Any]] = field(default_factory=list)
    doctor_actions: list[dict[str, Any]] = field(default_factory=list)
    mini_agent_runs: dict[str, MiniAgentRun] = field(default_factory=dict)
    missions: dict[str, MissionRecord] = field(default_factory=dict)
    builder_proposals: dict[str, BuilderProposalRecord] = field(default_factory=dict)
    builder_route_observations: list[dict[str, Any]] = field(default_factory=list)
    skills: dict[str, SkillRecord] = field(default_factory=dict)
    user_facts: dict[str, UserMemoryEntry] = field(default_factory=dict)
    preferences: dict[str, UserMemoryEntry] = field(default_factory=dict)
    environment_facts: dict[str, UserMemoryEntry] = field(default_factory=dict)
    _dirty_memory_entry_ids: set[str] = field(default_factory=set, init=False, repr=False)
    _memory_reinforcement_only_ids: set[str] = field(default_factory=set, init=False, repr=False)
    _memory_checkpoint_path: Path | None = field(default=None, init=False, repr=False)
    # Up to where the history lists are known to be saved, see `runtime_persistence.SavedHistory`.
    _saved_history: Any = field(default=None, init=False, repr=False)
    # A save could not read what other processes saved. The next one has to.
    _merge_owed: bool = field(default=False, init=False, repr=False)
    # How many deletions this store has already followed, see `chat_deletion`.
    _deleted_messages: int = field(default=0, init=False, repr=False)
    # (database path, ids of the Doctor findings known to be saved there). A known one that is gone was deleted.
    _saved_doctor_actions: Any = field(default=None, init=False, repr=False)
    _removed_doctor_actions: set[str] = field(default_factory=set, init=False, repr=False)
    _saved_tasks: Any = field(default=None, init=False, repr=False)
    _code_mode_sessions: dict[str, dict[str, Any]] = field(default_factory=dict, init=False, repr=False)
    skill_execution_plans: dict[str, SkillExecutionPlan] = field(default_factory=dict)
    cancelled_mission_ids: set[str] = field(default_factory=set)
    task_frames: dict[str, TaskFrame] = field(default_factory=dict)
    active_task_frames: dict[str, str] = field(default_factory=dict)
    conversation_turns: dict[str, ConversationTurn] = field(default_factory=dict)
    conversation_branches: dict[str, ConversationBranch] = field(default_factory=dict)
    conversation_heads: dict[str, dict[str, str | None]] = field(default_factory=dict)
    conversation_commits: dict[str, set[str]] = field(default_factory=dict)
    conversation_ingress_ids: dict[str, set[str]] = field(default_factory=dict)
    conversation_events: list[dict[str, Any]] = field(default_factory=list)
    _conversation_events_by_conversation: dict[str, list[dict[str, Any]]] = field(default_factory=dict, init=False)
    _conversation_session_settings: dict[str, dict[str, Any]] = field(default_factory=dict, init=False)
    _latest_conversation_events: dict[tuple[str, str], tuple[int, dict[str, Any]]] = field(default_factory=dict, init=False)

    def __post_init__(self) -> None:
        self._rebuild_conversation_event_index()

    def remove_conversation_events(self, is_gone: Callable[[dict[str, Any]], bool]) -> None:
        with _CONVERSATION_INDEX:
            remaining = [row for row in self.conversation_events if not is_gone(row)]
            if len(remaining) == len(self.conversation_events):
                return
            self.conversation_events[:] = remaining
            # Records of another process stand at the end of the list, however old they are.
            self._rebuild_conversation_event_index(sorted(remaining, key=lambda row: str(row.get("created_at") or "")))
            self._saved_history = None

    def _rebuild_conversation_event_index(self, events: Iterable[dict[str, Any]] | None = None) -> None:
        index: dict[str, list[dict[str, Any]]] = {}
        latest = {}
        session_settings: dict[str, dict[str, Any]] = {}
        for event in self.conversation_events if events is None else events:
            if not isinstance(event, dict):
                continue
            conversation_id = event.get("conversation_id")
            if not isinstance(conversation_id, str):
                continue
            index.setdefault(conversation_id, []).append(event)
            latest[(conversation_id, event.get("event_type"))] = (len(index[conversation_id]), event)
            if event.get("event_type") == "conversation.session_settings":
                settings = session_settings.setdefault(conversation_id, {})
                for key in _CONVERSATION_SESSION_SETTING_FIELDS:
                    if key in event:
                        settings[key] = event.get(key)
        self._conversation_events_by_conversation = index
        self._conversation_session_settings = session_settings
        self._latest_conversation_events = latest

    def index_saved_conversation_events(self, rows: Iterable[dict[str, Any]]) -> None:
        """Index rows that another process saved. An old one never counts as the latest."""
        added: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            if isinstance(row.get("conversation_id"), str):
                added.setdefault(row["conversation_id"], []).append(row)
        for conversation_id, saved in added.items():
            with _CONVERSATION_INDEX:
                ordered = sorted([*self._conversation_events_by_conversation.get(conversation_id, ()), *saved],
                                 key=lambda event: str(event.get("created_at") or ""))
                latest: dict[tuple[str, str], tuple[int, dict[str, Any]]] = {}
                settings: dict[str, Any] = {}
                for position, event in enumerate(ordered, 1):
                    latest[(conversation_id, event.get("event_type"))] = (position, event)
                    if event.get("event_type") == "conversation.session_settings":
                        settings.update({key: event.get(key) for key in _CONVERSATION_SESSION_SETTING_FIELDS if key in event})
                # Readers take no lock, so they only ever see finished values.
                self._conversation_events_by_conversation[conversation_id] = ordered
                self._latest_conversation_events.update(latest)
                if settings:
                    self._conversation_session_settings[conversation_id] = settings

    def set_conversation_events(self, events: list[dict[str, Any]]) -> None:
        self.conversation_events = events
        self._rebuild_conversation_event_index()

    def add_capsule(self, capsule: IntentCapsule) -> None:
        self.capsules[capsule.capsule_id] = capsule

    def get_capsule(self, capsule_id: str) -> IntentCapsule | None:
        return self.capsules.get(capsule_id)

    def add_event(self, event: Event) -> None:
        self.events.append(event)
        current = _REQUEST_RECORDS.get()
        if current is not None and current[0] is self:
            current[1].append(event)
        if (saver := _RECORD_SAVER.get()) is not None:
            saver.add_event(self, event)

    def list_events(self) -> list[Event]:
        return list(self.events)

    def add_audit_record(self, record: AuditRecord) -> None:
        self.audit_records.append(record)
        current = _REQUEST_RECORDS.get()
        if current is not None and current[0] is self:
            current[2].append(record)
        if (saver := _RECORD_SAVER.get()) is not None:
            saver.add_audit_record(self, record)

    def list_audit_records(self) -> list[AuditRecord]:
        return list(self.audit_records)

    def add_progress_update(self, update: ProgressUpdate) -> None:
        self.progress_updates.append(update)

    def list_progress_updates(self) -> list[ProgressUpdate]:
        return list(self.progress_updates)

    def add_scheduled_task(self, task: ScheduledTask) -> None:
        self.scheduled_tasks[task.task_id] = task

    def get_scheduled_task(self, task_id: str) -> ScheduledTask | None:
        return self.scheduled_tasks.get(task_id)

    def list_scheduled_tasks(self) -> list[ScheduledTask]:
        return list(self.scheduled_tasks.values())

    def add_reminder(self, reminder: ReminderRecord) -> None:
        self.reminders[reminder.task_id] = reminder

    def get_reminder(self, task_id: str) -> ReminderRecord | None:
        return self.reminders.get(task_id)

    def list_reminders(self) -> list[ReminderRecord]:
        return list(self.reminders.values())

    def remove_reminder(self, task_id: str) -> bool:
        """Remove a reminder by task_id. Returns True if it existed."""
        return self.reminders.pop(task_id, None) is not None

    def add_suspended_turn(self, suspended_turn: SuspendedTurn) -> None:
        with _SUSPENSIONS:
            self.suspended_turns[suspended_turn.approval_id] = suspended_turn
            self.suspended_turns_ended.discard(suspended_turn.approval_id)

    def get_suspended_turn(self, approval_id: str) -> SuspendedTurn | None:
        with _SUSPENSIONS:
            return self.suspended_turns.get(approval_id)

    def remove_suspended_turn(self, approval_id: str, *, expected: SuspendedTurn | None = None) -> None:
        # A synchronous caller can receive the admission receipt after the
        # worker has already asked the next question under the same key.
        with _SUSPENSIONS:
            if expected is None or self.suspended_turns.get(approval_id) == expected:
                self.suspended_turns.pop(approval_id, None)
                self.suspended_turns_ended.add(approval_id)

    def list_suspended_turns(self) -> list[SuspendedTurn]:
        with _SUSPENSIONS:
            return list(self.suspended_turns.values())

    def add_doctor_signal(self, route: SignalRoute) -> None:
        self.doctor_signals.append(route)

    def list_doctor_signals(self) -> list[SignalRoute]:
        return list(self.doctor_signals)

    def add_sentinel_signal(self, route: SignalRoute) -> None:
        self.sentinel_signals.append(route)

    def list_sentinel_signals(self) -> list[SignalRoute]:
        return list(self.sentinel_signals)

    def add_sentinel_escalation(self, escalation: SentinelEscalationArtifact) -> None:
        if self.get_sentinel_escalation(escalation.escalation_id) is not None:
            raise ValueError(f"Duplicate escalation_id: {escalation.escalation_id}")
        approval_id = escalation.approval_id
        if approval_id is not None and self.get_sentinel_escalation_by_approval_id(approval_id) is not None:
            raise ValueError(f"Duplicate approval linkage for approval_id={approval_id}")
        self.sentinel_escalations.append(escalation)

    def get_sentinel_escalation(self, escalation_id: str) -> SentinelEscalationArtifact | None:
        for escalation in self.sentinel_escalations:
            if escalation.escalation_id == escalation_id:
                return escalation
        return None

    def get_sentinel_escalation_by_approval_id(
        self,
        approval_id: str,
    ) -> SentinelEscalationArtifact | None:
        matched = [
            escalation
            for escalation in self.sentinel_escalations
            if escalation.approval_id == approval_id
        ]
        if not matched:
            return None
        if len(matched) > 1:
            raise ValueError(f"Ambiguous approval linkage for approval_id={approval_id}")
        return matched[0]

    def update_sentinel_escalation(self, escalation: SentinelEscalationArtifact) -> None:
        escalation_id = escalation.escalation_id
        approval_id = escalation.approval_id
        if approval_id is not None:
            for existing in self.sentinel_escalations:
                if existing.escalation_id != escalation_id and existing.approval_id == approval_id:
                    raise ValueError(f"Duplicate approval linkage for approval_id={approval_id}")
        for index, existing in enumerate(self.sentinel_escalations):
            if existing.escalation_id == escalation_id:
                self.sentinel_escalations[index] = escalation
                return
        raise KeyError(escalation_id)

    def list_sentinel_escalations(self) -> list[SentinelEscalationArtifact]:
        return list(self.sentinel_escalations)

    def add_approval_request(self, approval: ApprovalRequest) -> None:
        with _SUSPENSIONS:
            self.approval_requests[approval.approval_id] = approval

    def restore_missing_approval(self, approval_id: str, saved: "RuntimeStore") -> ApprovalRequest | None:
        """Install one continuation before publishing its review, unless a live decision won."""
        with _SUSPENSIONS:
            if (current := self.get_approval_request(approval_id)) is not None:
                return current
            if (review := saved.get_approval_request(approval_id)) is not None:
                if (turn := saved.get_suspended_turn(approval_id)) is not None:
                    self.suspended_turns.setdefault(approval_id, turn)
                self.add_approval_request(review)
            return review

    def get_approval_request(self, approval_id: str) -> ApprovalRequest | None:
        return self.approval_requests.get(approval_id)

    def list_approval_requests(self) -> list[ApprovalRequest]:
        return list(self.approval_requests.values())

    def add_permission_grant(self, grant: PermissionGrant) -> None:
        self.permission_grants[grant.grant_id] = grant

    def get_permission_grant(self, grant_id: str) -> PermissionGrant | None:
        return self.permission_grants.get(grant_id)

    def list_permission_grants(self) -> list[PermissionGrant]:
        return list(self.permission_grants.values())

    def add_boundary_permit(self, permit: BoundaryPermit) -> None:
        self.boundary_permits[permit.permit_id] = permit

    def get_boundary_permit(self, permit_id: str) -> BoundaryPermit | None:
        return self.boundary_permits.get(permit_id)

    def list_boundary_permits(self) -> list[BoundaryPermit]:
        return list(self.boundary_permits.values())

    def add_boundary_policy_rule(self, rule: BoundaryPolicyRule) -> None:
        self.boundary_policy_rules[rule.rule_id] = rule

    def get_boundary_policy_rule(self, rule_id: str) -> BoundaryPolicyRule | None:
        return self.boundary_policy_rules.get(rule_id)

    def list_boundary_policy_rules(self) -> list[BoundaryPolicyRule]:
        return list(self.boundary_policy_rules.values())

    def add_doctor_recommendation(self, recommendation: dict[str, Any]) -> None:
        self.doctor_recommendations.append(dict(recommendation))

    def list_doctor_recommendations(self) -> list[dict[str, Any]]:
        return [dict(recommendation) for recommendation in self.doctor_recommendations]

    def _user_memory_collection_for_kind(self, kind: UserMemoryKind) -> dict[str, UserMemoryEntry]:
        if kind is UserMemoryKind.FACT:
            return self.user_facts
        if kind is UserMemoryKind.PREFERENCE:
            return self.preferences
        if kind is UserMemoryKind.ENVIRONMENT_FACT:
            return self.environment_facts
        raise ValueError(f"Unsupported user memory kind: {kind}")

    def _drop_user_memory_entry(self, entry_id: str) -> None:
        self.user_facts.pop(entry_id, None)
        self.preferences.pop(entry_id, None)
        self.environment_facts.pop(entry_id, None)

    def remove_user_memory_entry(self, entry_id: str) -> bool:
        existing = self.get_user_memory_entry(entry_id)
        if existing is None:
            return False
        self._drop_user_memory_entry(entry_id)
        self._dirty_memory_entry_ids.add(entry_id)
        self._memory_reinforcement_only_ids.discard(entry_id)
        return True

    def add_user_memory_entry(self, entry: UserMemoryEntry) -> None:
        self._drop_user_memory_entry(entry.entry_id)
        self._user_memory_collection_for_kind(entry.kind)[entry.entry_id] = entry
        self._dirty_memory_entry_ids.add(entry.entry_id)
        self._memory_reinforcement_only_ids.discard(entry.entry_id)

    def update_user_memory_entry(self, entry: UserMemoryEntry) -> None:
        self.add_user_memory_entry(entry)

    def refresh_committed_user_memory(self, owner: str, entries: list[UserMemoryEntry]) -> None:
        """Refresh shared committed state without creating local write intents."""
        pending = self._dirty_memory_entry_ids - self._memory_reinforcement_only_ids
        latest = {entry.entry_id: entry for entry in entries if entry.owner == owner}
        for existing in self.list_user_memory_entries():
            if existing.owner == owner and existing.entry_id not in latest and existing.entry_id not in pending:
                self._drop_user_memory_entry(existing.entry_id)
        for entry in latest.values():
            if entry.entry_id not in pending:
                self._drop_user_memory_entry(entry.entry_id)
                self._user_memory_collection_for_kind(entry.kind)[entry.entry_id] = entry

    def get_user_memory_entry(self, entry_id: str) -> UserMemoryEntry | None:
        entry = self.user_facts.get(entry_id)
        if entry is not None:
            return entry
        entry = self.preferences.get(entry_id)
        if entry is not None:
            return entry
        return self.environment_facts.get(entry_id)

    def list_user_memory_entries(self, *, kind: UserMemoryKind | None = None) -> list[UserMemoryEntry]:
        if kind is not None:
            return sorted(
                self._user_memory_collection_for_kind(kind).values(),
                key=lambda entry: (entry.key, entry.entry_id),
            )
        entries = [*self.user_facts.values(), *self.preferences.values(), *self.environment_facts.values()]
        kind_order = {
            UserMemoryKind.FACT: 0,
            UserMemoryKind.PREFERENCE: 1,
            UserMemoryKind.ENVIRONMENT_FACT: 2,
        }
        return sorted(entries, key=lambda entry: (kind_order[entry.kind], entry.key, entry.entry_id))

    def add_conversation_turn(self, turn: ConversationTurn) -> None:
        self.conversation_turns[turn.turn_id] = turn

    def get_conversation_turn(self, turn_id: str) -> ConversationTurn | None:
        return self.conversation_turns.get(turn_id)

    def list_conversation_turns(self, conversation_id: str) -> list[ConversationTurn]:
        return [
            turn
            for turn in self.conversation_turns.values()
            if turn.conversation_id == conversation_id
        ]

    def add_conversation_branch(self, branch: ConversationBranch) -> None:
        self.conversation_branches[branch.branch_id] = branch

    def get_conversation_branch(self, branch_id: str) -> ConversationBranch | None:
        return self.conversation_branches.get(branch_id)

    def list_conversation_branches(self, conversation_id: str) -> list[ConversationBranch]:
        return [
            branch
            for branch in self.conversation_branches.values()
            if branch.conversation_id == conversation_id
        ]

    def set_conversation_head(
        self,
        conversation_id: str,
        *,
        active_branch_id: str | None,
        active_turn_id: str | None,
    ) -> None:
        self.conversation_heads[conversation_id] = {
            "active_branch_id": active_branch_id,
            "active_turn_id": active_turn_id,
        }

    def get_conversation_head(self, conversation_id: str) -> dict[str, str | None] | None:
        head = self.conversation_heads.get(conversation_id)
        if head is None:
            return None
        return dict(head)

    def add_committed_idempotency_key(self, conversation_id: str, idempotency_key: str) -> None:
        keys = self.conversation_commits.setdefault(conversation_id, set())
        keys.add(idempotency_key)

    def has_committed_idempotency_key(self, conversation_id: str, idempotency_key: str) -> bool:
        return idempotency_key in self.conversation_commits.get(conversation_id, set())

    def list_committed_idempotency_keys(self, conversation_id: str) -> set[str]:
        return set(self.conversation_commits.get(conversation_id, set()))

    def add_conversation_ingress_id(self, conversation_id: str, ingress_id: str) -> None:
        ingress_ids = self.conversation_ingress_ids.setdefault(conversation_id, set())
        ingress_ids.add(ingress_id)

    def has_conversation_ingress_id(self, conversation_id: str, ingress_id: str) -> bool:
        return ingress_id in self.conversation_ingress_ids.get(conversation_id, set())

    def list_conversation_ingress_ids(self, conversation_id: str) -> set[str]:
        return set(self.conversation_ingress_ids.get(conversation_id, set()))

    def add_conversation_event(self, event: dict[str, Any]) -> None:
        normalized = _normalize_conversation_event_record(event)
        with _CONVERSATION_INDEX:
            self.conversation_events.append(normalized)
            conversation_id = normalized.get("conversation_id")
            if isinstance(conversation_id, str):
                self._conversation_events_by_conversation.setdefault(conversation_id, []).append(normalized)
                self._latest_conversation_events[(conversation_id, normalized["event_type"])] = (
                    len(self._conversation_events_by_conversation[conversation_id]), normalized)
                if normalized.get("event_type") == "conversation.session_settings":
                    settings = self._conversation_session_settings.setdefault(conversation_id, {})
                    for key in _CONVERSATION_SESSION_SETTING_FIELDS:
                        if key in normalized:
                            settings[key] = normalized.get(key)
        observer = _CONVERSATION_EVENT_OBSERVER.get()
        if observer is not None:
            try:
                metadata = observer(deepcopy(normalized))
                if isinstance(metadata, dict):
                    # Retain correlation on later full checkpoints as well.
                    # Observers may add metadata, never replace event facts.
                    for key, value in metadata.items():
                        normalized.setdefault(key, deepcopy(value))
            except Exception:
                import logging
                logging.getLogger(__name__).warning("Conversation diagnostic persistence failed", exc_info=True)

    def get_conversation_session_setting(self, conversation_id: str, key: str) -> Any | None:
        return deepcopy(self._conversation_session_settings.get(conversation_id, {}).get(key))

    def conversation_event_types(self, conversation_id: str, prefix: str) -> list[str]:
        with _CONVERSATION_INDEX:
            return [event_type for conversation, event_type in self._latest_conversation_events
                    if conversation == conversation_id and event_type.startswith(prefix)]

    def latest_conversation_event_after_reset(self, conversation_id: str, event_type: str) -> dict[str, Any] | None:
        row = self._latest_conversation_events.get((conversation_id, event_type))
        reset = self._latest_conversation_events.get((conversation_id, "conversation.session_reset"))
        if row is None or (reset is not None and row[0] <= reset[0]):
            return None
        return deepcopy(row[1])

    def list_conversation_events(self, conversation_id: str | None = None, *,
                                 event_types: tuple[str, ...] | None = None) -> list[dict[str, Any]]:
        if conversation_id is None:
            events = self.conversation_events
        else:
            events = self._conversation_events_by_conversation.get(conversation_id, [])
        selected_types = frozenset(event_types) if event_types is not None else None
        return [deepcopy(event) for event in events
                if selected_types is None or event.get('event_type') in selected_types]

    def read_conversation_events(self, event_types: tuple[str, ...]) -> list[dict[str, Any]]:
        """Every saved event of these types for a caller that only reads them.

        The rows are new, but what they hold still belongs to the store. Copying years of saved
        tool results took longer than searching them.
        """
        return [dict(event) for event in tuple(self.conversation_events) if event.get("event_type") in event_types]

    def conversation_event_of_turn(self, conversation_id: str, event_type: str, turn_id: str) -> dict[str, Any] | None:
        """The newest event of one request, however long ago it was. Only that one is copied."""
        for event in reversed(self._conversation_events_by_conversation.get(conversation_id, ())):
            if event.get("turn_id") == turn_id and event.get("event_type") == event_type:
                return deepcopy(event)
        return None

    def list_recent_conversation_events(
        self,
        conversation_id: str | None = None,
        *,
        event_type: str | None = None,
        limit: int = 25,
    ) -> list[dict[str, Any]]:
        if limit <= 0:
            return []
        if conversation_id is not None and event_type is not None:
            # The index knows the newest event of each kind. A search for a rare one, such as the last reset,
            # walks through years of events, and a full memory has to fetch each of them back from the disk.
            latest = self._latest_conversation_events.get((conversation_id, event_type))
            if latest is None or limit == 1:
                return [] if latest is None else [deepcopy(latest[1])]
        selected: list[dict[str, Any]] = []
        events = self.conversation_events if conversation_id is None else self._conversation_events_by_conversation.get(
            conversation_id, []
        )
        for event in reversed(events):
            if event_type is not None and event.get("event_type") != event_type:
                continue
            selected.append(deepcopy(event))
            if len(selected) >= limit:
                break
        selected.reverse()
        return selected

    def list_recent_conversation_events_after_reset(
        self,
        conversation_id: str,
        *,
        event_type: str | None = None,
        limit: int = 25,
    ) -> list[dict[str, Any]]:
        if limit <= 0:
            return []
        selected: list[dict[str, Any]] = []
        for event in reversed(self._conversation_events_by_conversation.get(conversation_id, [])):
            if event.get("event_type") == "conversation.session_reset":
                break
            if event_type is not None and event.get("event_type") != event_type:
                continue
            selected.append(deepcopy(event))
            if len(selected) >= limit:
                break
        selected.reverse()
        return selected

    def list_recent_requests_after_reset(self, conversation_id: str, *, limit: int) -> list[dict[str, Any]]:
        """The user's own newest messages with their files, without copying any tool results.

        Reports of scheduled jobs and receipts of approvals are chat turns too, but nobody wrote them. "newer" counts
        every turn after a message, as `list_conversation_chat_turns` returns them.
        """
        rows, files, newer = [], {}, 0
        for event in reversed(self._conversation_events_by_conversation.get(conversation_id, [])):
            kind = event.get("event_type")
            if kind == "conversation.session_reset" or len(rows) >= limit and kind == "conversation.chat_turn":
                break
            if kind == "conversation.source_attachments":
                files.setdefault(event.get("turn_id"), [
                    str(row["path"]) for row in event.get("attachments") or () if isinstance(row, dict) and row.get("path")])
            elif kind == "conversation.chat_turn":
                message = event.get("user_message")
                if not isinstance(message, str) or not isinstance(event.get("assistant_reply"), str):
                    continue
                if event.get("source") != "cron" and not event.get("approval_resume"):
                    rows.append({"turn_id": event.get("turn_id"), "user": message, "at": event.get("created_at"), "newer": newer})
                newer += 1
        return [{**row, "files": files.get(row["turn_id"], [])} for row in reversed(rows)]

    def list_conversation_chat_turns(
        self,
        conversation_id: str,
        *,
        limit: int | None = None,
    ) -> list[dict[str, str]]:
        from nullion.chat_history_projection import model_history_user_message

        chat_turns: list[dict[str, str]] = []
        events = (
            self.list_recent_conversation_events_after_reset(
                conversation_id,
                event_type="conversation.chat_turn",
                limit=limit,
            )
            if limit is not None
            else self.list_conversation_events(conversation_id)
        )
        for event in events:
            if event.get("event_type") == "conversation.session_reset":
                chat_turns = []
                continue
            if event.get("event_type") != "conversation.chat_turn":
                continue
            user_message = model_history_user_message(event, approval_lookup=self.get_approval_request)
            assistant_reply = event.get("assistant_reply")
            if not isinstance(user_message, str) or not isinstance(assistant_reply, str):
                continue
            chat_turns.append({"user": user_message, "assistant": assistant_reply})
        return chat_turns

    def add_doctor_action(self, action: dict[str, Any]) -> None:
        normalized = _normalize_doctor_action_record(action)
        action_id = normalized["action_id"]
        if self.get_doctor_action(action_id) is not None:
            raise ValueError(f"Duplicate doctor action_id: {action_id}")
        now = datetime.now(UTC).isoformat()
        normalized.setdefault("created_at", now)
        normalized.setdefault("updated_at", normalized["created_at"])
        self.doctor_actions.append(normalized)

    def get_doctor_action(self, action_id: str) -> dict[str, Any] | None:
        for action in self.doctor_actions:
            if action["action_id"] == action_id:
                return dict(action)
        return None

    def update_doctor_action(self, action: dict[str, Any]) -> None:
        normalized = _normalize_doctor_action_record(action)
        action_id = normalized["action_id"]
        for index, existing in enumerate(self.doctor_actions):
            if existing["action_id"] == action_id:
                normalized.setdefault("created_at", existing.get("created_at") or datetime.now(UTC).isoformat())
                normalized["updated_at"] = datetime.now(UTC).isoformat()
                # A status change rebuilds the record from its core fields.
                for field in ("details", "announced_at"):
                    if field in existing:
                        normalized.setdefault(field, existing[field])
                self.doctor_actions[index] = normalized
                return
        raise KeyError(action_id)

    def list_doctor_actions(self) -> list[dict[str, Any]]:
        return [dict(action) for action in self.doctor_actions]

    def remove_doctor_action(self, action_id: str) -> bool:
        for index, action in enumerate(self.doctor_actions):
            if action["action_id"] == action_id:
                del self.doctor_actions[index]
                self._removed_doctor_actions.add(action_id)
                return True
        return False

    def add_doctor_action_object(self, action: DoctorAction, *, action_type: str) -> None:
        self.add_doctor_action(_doctor_action_record_from_object(action, action_type=action_type))

    def get_doctor_action_object(self, action_id: str) -> tuple[DoctorAction, str] | None:
        record = self.get_doctor_action(action_id)
        if record is None:
            return None
        action, action_type = _doctor_action_object_from_record(record)
        return action, action_type

    def update_doctor_action_object(self, action: DoctorAction, *, action_type: str) -> None:
        self.update_doctor_action(_doctor_action_record_from_object(action, action_type=action_type))

    def list_doctor_action_objects(self) -> list[tuple[DoctorAction, str]]:
        return [_doctor_action_object_from_record(action) for action in self.doctor_actions]

    def add_mini_agent_run(self, run: MiniAgentRun) -> None:
        self.mini_agent_runs[run.run_id] = run

    def get_mini_agent_run(self, run_id: str) -> MiniAgentRun | None:
        return self.mini_agent_runs.get(run_id)

    def list_mini_agent_runs(self) -> list[MiniAgentRun]:
        return list(self.mini_agent_runs.values())

    def remove_mini_agent_run(self, run_id: str) -> bool:
        return self.mini_agent_runs.pop(run_id, None) is not None

    def add_mission(self, mission: MissionRecord) -> None:
        self.missions[mission.mission_id] = mission

    def get_mission(self, mission_id: str) -> MissionRecord | None:
        return self.missions.get(mission_id)

    def list_missions(self) -> list[MissionRecord]:
        return list(self.missions.values())

    def add_builder_proposal(self, proposal: BuilderProposalRecord) -> None:
        self.builder_proposals[proposal.proposal_id] = proposal

    def get_builder_proposal(self, proposal_id: str) -> BuilderProposalRecord | None:
        return self.builder_proposals.get(proposal_id)

    def list_builder_proposals(self) -> list[BuilderProposalRecord]:
        return list(self.builder_proposals.values())

    def add_builder_route_observation(self, observation: dict[str, Any]) -> None:
        if not isinstance(observation, dict):
            return
        from nullion.builder_routes import trim_route_observations

        self.builder_route_observations.append(deepcopy(observation))
        self.builder_route_observations = trim_route_observations(self.builder_route_observations)

    def list_builder_route_observations(self) -> list[dict[str, Any]]:
        return [deepcopy(row) for row in self.builder_route_observations]

    def set_skill_execution_plan(self, capsule_id: str, plan: SkillExecutionPlan) -> None:
        self.skill_execution_plans[capsule_id] = plan

    def get_skill_execution_plan(self, capsule_id: str) -> SkillExecutionPlan | None:
        return self.skill_execution_plans.get(capsule_id)

    def list_skill_execution_plans(self) -> dict[str, SkillExecutionPlan]:
        return dict(self.skill_execution_plans)

    def cancel_mission(self, mission_id: str) -> None:
        """Mark a mission as cancelled so run_mission exits cleanly after the current step."""
        self.cancelled_mission_ids.add(mission_id)

    def is_mission_cancelled(self, mission_id: str) -> bool:
        return mission_id in self.cancelled_mission_ids

    def clear_mission_cancel(self, mission_id: str) -> None:
        self.cancelled_mission_ids.discard(mission_id)

    def add_task_frame(self, frame: TaskFrame) -> None:
        self.task_frames[frame.frame_id] = frame

    def get_task_frame(self, frame_id: str) -> TaskFrame | None:
        return self.task_frames.get(frame_id)

    def remove_task_frame(self, frame_id: str) -> bool:
        frame = self.task_frames.pop(frame_id, None)
        if frame is None:
            return False
        stale_conversations = [
            conversation_id
            for conversation_id, active_frame_id in self.active_task_frames.items()
            if active_frame_id == frame_id
        ]
        for conversation_id in stale_conversations:
            self.active_task_frames.pop(conversation_id, None)
        return True

    def list_task_frames(self, conversation_id: str) -> list[TaskFrame]:
        return [
            frame
            for frame in self.task_frames.values()
            if frame.conversation_id == conversation_id
        ]

    def set_active_task_frame_id(self, conversation_id: str, frame_id: str | None) -> None:
        if frame_id is None:
            self.active_task_frames.pop(conversation_id, None)
            return
        self.active_task_frames[conversation_id] = frame_id

    def get_active_task_frame_id(self, conversation_id: str) -> str | None:
        return self.active_task_frames.get(conversation_id)
