"""Admit, supervise and cancel delegated work on the owning event loop."""

from __future__ import annotations

import asyncio
import logging
import os
import threading
import time
from functools import lru_cache
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime
from typing import Any

from nullion.agent_turn.planning import (
    _apply_planner_timeout_policy,
    _context_input_for_task,
    _effective_task_timeout_seconds,
    _expand_planner_group_tool_scopes,
    _group_uses_planner_budget,
    _mini_agent_run_metadata_for_task,
    _mini_agent_run_with_current_task_metadata,
    _mini_agent_runner_concurrency_limit,
    _planner_task_max_continuations,
    _planner_task_max_iterations,
    _publish_task_result_context,
    _task_is_scheduled_background_run,
    _bind_task_files,
)
from nullion.agent_turn.state import (
    DispatchResult,
    _messaging_target_from_conversation_id,
)
from nullion.mini_agent_runs import (
    MiniAgentRunStatus,
    create_mini_agent_run,
    transition_mini_agent_run_status,
)
from nullion.suspended_turns import SuspendedTurn
from nullion.tools import ToolRegistry

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class _QueuedContinuation:
    suspension: SuspendedTurn
    result: Any
    claim: Any

    async def acquire(self, registry) -> bool:
        from nullion.task_queue import TaskStatus

        if not self.claim:
            return True
        key = self.suspension.task_id
        current = registry.get_task(key)
        if not current or current.status != TaskStatus.QUEUED:
            return False
        if await asyncio.to_thread(self.claim):
            return True
        # Another worker owns execution. Do not publish a second result.
        await registry.update_task(
            key, expected_status=TaskStatus.QUEUED, status=TaskStatus.WAITING_INPUT, result=self.result
        )
        return False


def _delegated_pause_store(policy_store: Any, approval_store: Any) -> Any | None:
    for store in (policy_store, approval_store):
        if store is not None and hasattr(store, "add_suspended_turn"):
            return store
    return None


def _store_delegated_pause_suspended_turn(
    policy_store: Any,
    approval_store: Any,
    *,
    task: Any,
    result: Any,
    agent_id: str | None,
    receipts=(),
    resumed=None,
) -> None:
    from nullion.agent_turn.approvals import delegated_pause_rows

    if getattr(result, "status", None) != "partial":
        return
    resume_token = getattr(result, "resume_token", None)
    if not isinstance(resume_token, dict) or not resume_token:
        return
    store = _delegated_pause_store(policy_store, approval_store)
    if store is None:
        return
    approval_id = resume_token.get("approval_id")
    pause_id = str(approval_id or f"task:{task.task_id}")
    try:
        previous = store.get_suspended_turn(pause_id)
        if previous and (
            previous.conversation_id != task.conversation_id
            or previous.task_id not in {None, task.task_id}
            or previous.group_id not in {None, task.group_id}
        ):
            raise ValueError("This pause belongs to a different task.")
        store.add_suspended_turn(
            SuspendedTurn(
                approval_id=pause_id,
                conversation_id=str(task.conversation_id),
                chat_id=_messaging_target_from_conversation_id(str(task.conversation_id)),
                message=str(task.description),
                request_id=None,
                message_id=None,
                created_at=datetime.now(UTC),
                task_id=str(task.task_id),
                group_id=str(task.group_id),
                agent_id=str(agent_id or task.agent_id or ""),
                resume_token=dict(resume_token),
                messages_snapshot=previous.messages_snapshot if previous else None,
                pending_tool_calls=delegated_pause_rows(store, previous, receipts, resumed),
            )
        )
    except Exception:
        logger.warning("Could not persist delegated task pause for %s", task.task_id, exc_info=True)
        raise


@lru_cache(maxsize=1)
def _group_adapter():
    from pydantic import TypeAdapter
    from nullion.task_queue import TaskGroup

    return TypeAdapter(TaskGroup)


def _restartable(group):
    from nullion.task_queue import TaskDependencies, TaskStatus

    # A dependent can be unblocked before its worker is queued. Never
    # persist that interval as if the step were still waiting on approval.
    return (
        all(t.is_terminal() or t.status in {TaskStatus.BLOCKED, TaskStatus.WAITING_INPUT} for t in group.tasks)
        and not TaskDependencies(group.tasks).unlocked()
    )


def _checkpoint_waiters(store, group):
    """One typed snapshot per quiescent group, kept private with its waiting actions."""
    from nullion.runtime_persistence import checkpoint_pending_approvals
    from nullion.task_queue import TaskStatus

    if not store or not hasattr(store, "get_suspended_turn"):
        return
    waiting = [t for t in group.tasks if t.status == TaskStatus.WAITING_INPUT]
    if not waiting:
        return
    # Never restart an in-flight sibling or infer that its write completed.
    snapshot = _group_adapter().dump_python(group, mode="json") if _restartable(group) else None
    ids = []
    for task in waiting:
        token = task.result.resume_token if task.result else {}
        key = token.get("approval_id") or f"task:{task.task_id}"
        held = store.get_suspended_turn(key)
        if (
            held
            and held.task_id == task.task_id
            and held.group_id == group.group_id
            and held.resume_token == token
        ):
            if held.delegated_group != snapshot:
                # Multiple pauses can outlive one another. A sibling finishing
                # changes the saved group without replacing this approval.
                store.add_suspended_turn(
                    replace(held, delegated_group=snapshot, group_revision=held.group_revision + 1)
                )
            if token.get("approval_id"):
                from nullion.agent_turn.approvals import delegated_pauses

                ids.append(key)
                ids.extend(p.approval_id for p in delegated_pauses(store, held, held.pending_tool_calls))
    path = getattr(store, "_memory_checkpoint_path", None)
    if ids and path:
        checkpoint_pending_approvals(store, path, ids)


def _restorable_group(store, held):
    """Validate the saved group against current owners before claiming a decision."""
    from pydantic import ValidationError
    from nullion.task_queue import TaskStatus

    if not held or not held.delegated_group or store.get_suspended_turn(held.approval_id) != held:
        return None
    try:
        group = _group_adapter().validate_python(held.delegated_group)
    except ValidationError:
        logger.warning("Invalid task group checkpoint for %s", held.task_id)
        return None
    if (
        group.cancel_requested
        or group.group_id != held.group_id
        or group.conversation_id != held.conversation_id
        or not _restartable(group)
        or not any(t.task_id == held.task_id and t.status == TaskStatus.WAITING_INPUT for t in group.tasks)
    ):
        return None
    for task in group.tasks:
        if task.group_id != group.group_id or task.conversation_id != group.conversation_id:
            return None
        if task.is_terminal():
            continue
        allowed = {MiniAgentRunStatus.PENDING}
        if task.status == TaskStatus.WAITING_INPUT:
            token = task.result.resume_token if task.result else {}
            saved = store.get_suspended_turn(token.get("approval_id") or f"task:{task.task_id}")
            if (
                not saved
                or saved.task_id != task.task_id
                or saved.resume_token != token
                or saved.group_id != group.group_id
                or saved.conversation_id != group.conversation_id
            ):
                return None
            allowed.add(MiniAgentRunStatus.WAITING_INPUT)
        run = store.get_mini_agent_run(task.task_id)
        if run and (run.status not in allowed or run.capsule_id != group.group_id):
            return None
    return group


def restorable_run_ids(store):
    """Pending dependencies are live only while their owning pause can be resumed."""
    from nullion.task_queue import TaskStatus

    protected = set()
    for held in store.list_suspended_turns():
        if (
            not held.delegated_group
            or not (held.resume_token or {}).get("suspension_id")
            or (held.task_id, held.group_id) in protected
        ):
            continue
        if group := _restorable_group(store, held):
            protected.update(
                (task.task_id, group.group_id)
                for task in group.tasks
                if task.status in {TaskStatus.BLOCKED, TaskStatus.WAITING_INPUT}
            )
    return protected


def _group_all_quiescent(group: Any) -> bool:
    from nullion.task_queue import TaskStatus

    return all(
        task.is_terminal() or task.status is TaskStatus.WAITING_INPUT for task in getattr(group, "tasks", ()) or ()
    )


def _planner_summary_from_group(group: Any) -> str:
    metadata = getattr(group, "planner_metadata", None)
    if not isinstance(metadata, dict):
        return ""
    disposition = str(metadata.get("disposition") or "").strip()
    if not disposition:
        return ""
    label = disposition.replace("_", " ").title()
    tasks = metadata.get("tasks")
    task_count = len(tasks) if isinstance(tasks, list) else len(getattr(group, "tasks", ()) or ())
    if bool(metadata.get("needs_clarification")):
        return "Needs clarification"
    if not bool(metadata.get("valid", True)):
        return "Fallback to normal turn"
    if task_count:
        return f"{label} • {task_count} task{'s' if task_count != 1 else ''}"
    return label


def _task_disposition(result):
    """Map a producer result once. A partial report needs no approval."""
    from nullion.task_queue import TaskStatus, task_result_status

    status = task_result_status(result)
    if status == TaskStatus.COMPLETE:
        return status, MiniAgentRunStatus.COMPLETED, "task_complete"
    if status == TaskStatus.WAITING_INPUT:
        reason = (getattr(result, "resume_token", None) or {}).get("reason")
        return (
            status,
            MiniAgentRunStatus.WAITING_INPUT,
            "input_needed" if reason == "user_input" else "approval_needed",
        )
    if status == TaskStatus.CANCELLED:
        return status, MiniAgentRunStatus.CANCELLED, "task_cancelled"
    return status, MiniAgentRunStatus.FAILED, "task_failed"


class AgentDispatcher:
    # Declared here as class defaults so type checkers see them.
    _pool: Any = None
    _task_registry: Any = None
    _context_bus: Any = None
    _result_aggregator: Any = None
    _progress_queue: Any = None
    _aggregator_task: Any = None
    _deliver_fn: Any = None
    _checkpoint_fn: Any = None
    _supervisor_tasks: set[asyncio.Task] | None = None
    _runner_tasks_by_group: dict[str, dict[str, asyncio.Task]] | None = None
    _runner_semaphore: asyncio.Semaphore | None = None
    _dispatch_policy_store: Any = None
    _dispatcher_loop: Any = None
    _dispatcher_thread: threading.Thread | None = None

    def __init__(self) -> None:
        self._loop_lock = threading.Lock()
        self._delivery_surface = None
        self._admitted_pauses = {}

    def set_deliver_fn(self, fn: Any) -> None:
        """Set the callback used by the result aggregator to deliver text."""
        self._deliver_fn = fn
        if self._result_aggregator is not None:
            self._result_aggregator._deliver_fn = fn

    def set_checkpoint_fn(self, fn: Any) -> None:
        """Set the callback used to persist delegated-task state transitions."""
        self._checkpoint_fn = fn

    async def run_delivery_recovery(self, policy_store: Any, *, surface: str) -> None:
        """Deliver pending results and consume decisions on their originating adapter."""
        from nullion.result_aggregator import ResultAggregator
        from nullion.task_queue import TaskRegistry

        self._delivery_surface = surface
        recovery = ResultAggregator(
            deliver_fn=self._deliver_fn,
            task_registry=TaskRegistry(),
            outbox_path=getattr(policy_store, "checkpoint_path", None)
            or getattr(getattr(policy_store, "store", policy_store), "_memory_checkpoint_path", None),
        )
        recovery._recovery_surfaces = (surface,)
        while True:
            try:
                await recovery.retry_pending_deliveries()
                await self._apply_delegated_decisions(policy_store)
            except Exception:
                logger.warning("Could not recover pending %s deliveries", surface, exc_info=True)
            await asyncio.sleep(5)

    async def _apply_delegated_decisions(self, runtime):
        from nullion.approval_resume import delegated_decisions
        from nullion.approvals import ApprovalStatus
        from nullion.chat_operator import _resume_delegated_suspended_turn

        for held, status in await asyncio.to_thread(delegated_decisions, runtime, self._delivery_surface):
            if status is ApprovalStatus.DENIED:
                future = asyncio.run_coroutine_threadsafe(
                    self._cancel_waiter(runtime.store, held), self._ensure_dispatcher_loop()
                )
                await asyncio.wrap_future(future)
            elif runtime.active_tool_registry is not None:
                await asyncio.to_thread(
                    _resume_delegated_suspended_turn,
                    runtime,
                    suspended_turn=held,
                    agent_orchestrator=self,
                    tool_registry=runtime.active_tool_registry,
                )

    async def _cancel_waiter(self, store, held):
        task, group, restored = await self._locate_waiter(held.task_id, held, store)
        if task and await self.cancel_task(task.task_id):
            await asyncio.to_thread(_checkpoint_waiters, store, group)
            if restored and not group.all_terminal():
                supervisor = asyncio.create_task(
                    self._supervise_dispatch_group(group.group_id, policy_store=store),
                    name=f"supervise-{group.group_id}",
                )
                self._supervisor_tasks.add(supervisor)

    def _track_runner_task(self, group_id: str, task_id: str, runner: asyncio.Task) -> None:
        if self._runner_tasks_by_group is None:
            self._runner_tasks_by_group = {}
        group = self._runner_tasks_by_group.setdefault(group_id, {})
        group[task_id] = runner

        def release(done: asyncio.Task) -> None:
            if group.get(task_id) is done:
                group.pop(task_id)
            if not group and self._runner_tasks_by_group.get(group_id) is group:
                self._runner_tasks_by_group.pop(group_id)

        runner.add_done_callback(release)

    def _runner_task_active_for_task(self, group_id: str, task_id: str) -> bool:
        runner = (self._runner_tasks_by_group or {}).get(group_id, {}).get(task_id)
        return runner is not None and not runner.done()

    def _spawn_runner_task(
        self,
        task: Any,
        *,
        runner: Any,
        group: Any,
        tool_registry: ToolRegistry,
        policy_store: Any,
        approval_store: Any,
        name: str,
        suspension: SuspendedTurn | None = None,
    ) -> asyncio.Task:
        existing = (self._runner_tasks_by_group or {}).get(group.group_id, {}).get(task.task_id)
        if existing is not None and not existing.done():
            return existing
        runner_task = asyncio.create_task(
            self._run_task(
                task,
                runner=runner,
                group=group,
                tool_registry=tool_registry,
                policy_store=policy_store,
                approval_store=approval_store,
                suspension=suspension,
            ),
            name=name,
        )
        self._track_runner_task(str(group.group_id), task.task_id, runner_task)
        return runner_task

    def _checkpoint_dispatch_state(self) -> None:
        fn = self._checkpoint_fn
        if fn is None:
            return
        try:
            result = fn()
            if asyncio.iscoroutine(result):
                logger.debug("Ignoring asynchronous mini-agent checkpoint callback")
        except Exception:
            logger.debug("Could not checkpoint mini-agent dispatch state", exc_info=True)

    async def _finalize_terminal_dispatch_group(self, group_id: str) -> None:
        if self._task_registry is None:
            return
        group = self._task_registry.get_group(group_id)
        if group is None or not group.all_terminal():
            return
        if self._context_bus is not None:
            self._context_bus.clear_group(group_id)
        if self._result_aggregator is not None:
            await self._result_aggregator.finalize_group(group)

    def _ensure_dispatcher_loop(self) -> asyncio.AbstractEventLoop:
        """Return the persistent loop used by sync chat adapters for background dispatch."""
        from concurrent.futures import Future

        with self._loop_lock:
            loop = self._dispatcher_loop
            if loop is not None and loop.is_running():
                return loop
            ready = Future()

            def run_loop():
                # Runner closes async generators, tasks and the default executor.
                with asyncio.Runner() as runner:
                    owned = runner.get_loop()
                    owned.call_soon(ready.set_result, owned)
                    owned.run_forever()

            thread = threading.Thread(target=run_loop, name="nullion-mini-agent-dispatcher", daemon=True)
            thread.start()
            self._dispatcher_loop = ready.result(timeout=5)
            self._dispatcher_thread = thread
            return self._dispatcher_loop

    def dispatch_request_sync(self, *, timeout_s: float = 30.0, **kwargs: Any) -> "DispatchResult":
        """Only an unaccepted proposal may time out into another execution."""
        from concurrent.futures import FIRST_COMPLETED, Future, wait

        admission = Future()
        loop = self._ensure_dispatcher_loop()
        future = asyncio.run_coroutine_threadsafe(self.dispatch_request(_admission=admission, **kwargs), loop)
        try:
            return future.result(timeout=timeout_s)
        except TimeoutError:
            if admission.cancel():
                future.cancel()
                raise
            # Dispatch has crossed the commit point. Return its existing
            # acknowledgement, never run the same request a second time.
            wait((future, admission), return_when=FIRST_COMPLETED)
            return admission.result() if admission.done() else future.result()

    def _record_dispatch_task_run_pending(self, store: Any, task: Any) -> None:
        if store is None or not hasattr(store, "add_mini_agent_run"):
            return
        try:
            if hasattr(store, "get_mini_agent_run") and store.get_mini_agent_run(task.task_id) is not None:
                return
            store.add_mini_agent_run(
                create_mini_agent_run(
                    run_id=task.task_id,
                    capsule_id=task.group_id,
                    mini_agent_type=task.title or "general",
                    created_at=getattr(task, "created_at", None) or datetime.now(UTC),
                    metadata=_mini_agent_run_metadata_for_task(task),
                )
            )
        except Exception:
            logger.debug("Could not record pending mini-agent run", exc_info=True)

    def _transition_dispatch_task_run(
        self,
        store: Any,
        task: Any,
        status: MiniAgentRunStatus,
        *,
        result_summary: str | None = None,
    ) -> None:
        if store is None or not hasattr(store, "get_mini_agent_run") or not hasattr(store, "add_mini_agent_run"):
            return
        try:
            existing = store.get_mini_agent_run(task.task_id)
            if existing is None:
                self._record_dispatch_task_run_pending(store, task)
                existing = store.get_mini_agent_run(task.task_id)
            if existing is None:
                return
            existing = replace(existing, status=MiniAgentRunStatus(existing.status))
            changed = _mini_agent_run_with_current_task_metadata(existing, task)
            if changed.status is MiniAgentRunStatus.PENDING and status in {
                MiniAgentRunStatus.COMPLETED,
                MiniAgentRunStatus.FAILED,
            }:
                changed = transition_mini_agent_run_status(changed, MiniAgentRunStatus.RUNNING)
            changed = transition_mini_agent_run_status(changed, status, result_summary=result_summary)
            if changed != existing:
                store.add_mini_agent_run(
                    replace(
                        changed,
                        metadata={
                            **changed.metadata,
                            "transition_index": (existing.metadata or {}).get("transition_index", 0) + 1,
                        },
                    )
                )
        except Exception:
            # A late runner cannot overwrite a persisted terminal status.
            logger.warning("Could not transition mini-agent run status", exc_info=True)

    def _supervision_interval_seconds(self) -> float:
        raw_value = os.environ.get("NULLION_MINI_AGENT_SUPERVISION_INTERVAL_SECONDS", "10").strip()
        try:
            return max(0.1, float(raw_value))
        except ValueError:
            return 10.0

    def _supervision_timeout_grace_seconds(self) -> float:
        raw_value = os.environ.get("NULLION_MINI_AGENT_SUPERVISION_GRACE_SECONDS", "5").strip()
        try:
            return max(0.0, float(raw_value))
        except ValueError:
            return 5.0

    async def _emit_supervised_status(self, conversation_id: str, text: str, **kwargs: Any) -> bool:
        deliver_fn = self._deliver_fn
        if deliver_fn is None:
            return False
        try:
            result = deliver_fn(conversation_id, text, **kwargs)
            if asyncio.iscoroutine(result):
                result = await result
            return result is not False
        except Exception:
            logger.debug("Could not deliver Mini-Agent supervision status", exc_info=True)
            return False

    def _record_planner_dependency_doctor_action(
        self,
        store: Any,
        *,
        group: Any,
        task: Any,
        reason: str,
    ) -> None:
        if store is None or not hasattr(store, "add_doctor_action"):
            return
        group_id = str(getattr(group, "group_id", "") or getattr(task, "group_id", "") or "").strip()
        task_id = str(getattr(task, "task_id", "") or "").strip()
        if not group_id or not task_id:
            return
        action_id = f"act-planner-dependency-{group_id}-{task_id}"
        try:
            if hasattr(store, "get_doctor_action") and store.get_doctor_action(action_id) is not None:
                return
            store.add_doctor_action(
                {
                    "action_id": action_id,
                    "owner": "doctor",
                    "status": "pending",
                    "action_type": "investigate",
                    "recommendation_code": "investigate_planner_dependency_failure",
                    "summary": "Planner mission dependency failed during active supervision.",
                    "severity": "medium",
                    "reason": None,
                    "source_reason": (
                        "source=planner_supervisor;"
                        "issue_type=failed_dependency;"
                        f"group_id={group_id};"
                        f"task_id={task_id};"
                        f"detail={reason}"
                    ),
                    "error": None,
                }
            )
        except Exception:
            logger.debug("Could not record planner dependency Doctor action", exc_info=True)

    async def _supervise_dispatch_group(self, group_id: str, *, policy_store: Any) -> None:
        """Close stranded work without starting a second producer or bypassing prerequisites."""
        from nullion.mini_agent_runner import ProgressUpdate
        from nullion.task_queue import TaskResult, TaskStatus

        interval = self._supervision_interval_seconds()
        grace = self._supervision_timeout_grace_seconds()
        last_status_at = 0.0
        try:
            while True:
                await asyncio.sleep(interval)
                if self._task_registry is None:
                    return
                group = self._task_registry.get_group(group_id)
                if group is None:
                    return
                if group.all_terminal():
                    await self._finalize_terminal_dispatch_group(group_id)
                    return
                now = datetime.now(UTC)
                from nullion.task_queue import TaskDependencies

                dependencies = TaskDependencies(group.tasks)
                failures: list[tuple[Any, str]] = []
                for task in group.tasks:
                    if task.is_terminal() or task.status == TaskStatus.WAITING_INPUT:
                        continue
                    failed_dependency_ids = dependencies.failed_roots(task.task_id)
                    if failed_dependency_ids:
                        failures.append((task, f"Dependency failed: {', '.join(failed_dependency_ids)}"))
                        continue
                    if task.status is not TaskStatus.RUNNING or task.started_at is None:
                        continue
                    started_at = task.started_at
                    if started_at.tzinfo is None:
                        started_at = started_at.replace(tzinfo=UTC)
                    allowed_seconds = _effective_task_timeout_seconds(task, group) + grace
                    age_seconds = (now - started_at).total_seconds()
                    if age_seconds >= allowed_seconds:
                        if _task_is_scheduled_background_run(task):
                            continue
                        if self._runner_task_active_for_task(group_id, task.task_id):
                            continue
                        failures.append(
                            (
                                task,
                                f"Timed out after {int(age_seconds)}s without reaching a terminal state.",
                            )
                        )

                for task, reason in failures:
                    result = TaskResult(task_id=task.task_id, status="failure", error=reason)
                    if task.is_terminal() or task.status == TaskStatus.WAITING_INPUT:
                        continue
                    failed = await self._task_registry.update_task(
                        task.task_id,
                        expected_status=task.status,
                        status=TaskStatus.FAILED,
                        completed_at=now,
                        result=result,
                    )
                    if failed is None:
                        continue
                    self._record_planner_dependency_doctor_action(
                        policy_store,
                        group=group,
                        task=failed,
                        reason=reason,
                    )
                    self._transition_dispatch_task_run(
                        policy_store,
                        task,
                        MiniAgentRunStatus.FAILED,
                        result_summary=reason,
                    )
                    if self._progress_queue is not None:
                        await self._progress_queue.put(
                            ProgressUpdate(
                                agent_id=task.agent_id or "supervisor",
                                task_id=task.task_id,
                                group_id=task.group_id,
                                kind="task_failed",
                                message=reason,
                            )
                        )

                if failures:
                    self._checkpoint_dispatch_state()

                group = self._task_registry.get_group(group_id)
                if group is not None and group.all_terminal():
                    # Supervisor-created terminal transitions do not pass
                    # through a runner task, so finalize them here before
                    # treating the group as quiet.
                    await self._finalize_terminal_dispatch_group(group_id)
                    return
                if group is None or _group_all_quiescent(group):
                    return
                monotonic_now = time.monotonic()
                if monotonic_now - last_status_at >= interval:
                    last_status_at = monotonic_now
                    from nullion.task_status_format import build_task_status_card

                    card = build_task_status_card(
                        group.tasks,
                        parallel=group.planner_metadata.get("disposition") == "parallel_mission",
                        planner_summary=_planner_summary_from_group(group),
                        subject=group.original_message,
                    )
                    await self._emit_supervised_status(
                        group.conversation_id,
                        card.render_text(),
                        planner_card=card,
                        is_status=True,
                        group_id=group.group_id,
                        status_kind="task_summary",
                    )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.debug("Mini-Agent supervision failed for group %s", group_id, exc_info=True)
        finally:
            if self._supervisor_tasks is not None:
                current = asyncio.current_task()
                if current is not None:
                    self._supervisor_tasks.discard(current)

    def shutdown_dispatcher_sync(self, *, timeout_s: float = 5.0) -> None:
        """Stop the background dispatcher loop created for synchronous adapters."""
        loop = self._dispatcher_loop
        if loop is None or not loop.is_running():
            return
        future = asyncio.run_coroutine_threadsafe(self.shutdown_dispatcher(), loop)
        future.result(timeout=timeout_s)
        loop.call_soon_threadsafe(loop.stop)
        if self._dispatcher_thread is not None:
            self._dispatcher_thread.join(timeout=timeout_s)
        self._dispatcher_loop = None
        self._dispatcher_thread = None

    async def dispatch_request(
        self,
        *,
        conversation_id: str,
        principal_id: str,
        user_message: str,
        tool_registry: ToolRegistry,
        policy_store: Any,
        approval_store: Any,
        available_tools: list[str] | None = None,
        single_task_fast_path: bool = True,
        dag_plan: Any | None = None,
        preferred_group_id: str | None = None,
        requires_artifact_delivery: bool = False,
        required_artifact_kind: str | None = None,
        owner_details_allowed: bool | None = None,
        _admission: Any = None,
    ) -> "DispatchResult":
        """Decompose *user_message* and dispatch tasks to mini-agents.

        Returns immediately with an acknowledgment. Task execution continues in
        background asyncio tasks. Single-task requests use run_turn() directly.
        """
        from nullion.deep_agent_profiles import deep_agent_tool_profile_metadata
        from nullion.mini_agent_runner import MiniAgentRunner
        from nullion.task_decomposer import TaskDecomposer
        from nullion.task_queue import TaskGroup, TaskStatus
        from nullion.task_status_format import (
            build_task_status_card,
            format_task_status_activity_detail,
            format_task_status_line,
        )

        tool_definitions = tool_registry.list_tool_definitions()
        tools = available_tools or [t.get("name", "") for t in tool_definitions]
        tool_profile_metadata = deep_agent_tool_profile_metadata(tool_definitions)
        # Decompose.
        decomposer = TaskDecomposer(model_client=self.model_client)
        group: TaskGroup = await asyncio.to_thread(
            decomposer.decompose,
            user_message,
            conversation_id=conversation_id,
            principal_id=principal_id,
            available_tools=tools,
            dag_plan=dag_plan,
            requires_artifact_delivery=requires_artifact_delivery,
            required_artifact_kind=required_artifact_kind,
            tool_profile_metadata=tool_profile_metadata,
        )
        preferred_group_id = str(preferred_group_id or "").strip()
        if preferred_group_id and preferred_group_id != group.group_id:
            group = replace(
                group,
                group_id=preferred_group_id,
                tasks=[replace(task, group_id=preferred_group_id) for task in group.tasks],
            )
        group = _expand_planner_group_tool_scopes(
            group,
            available_tools=tools,
            tool_profile_metadata=tool_profile_metadata,
        )
        if owner_details_allowed is not None:
            # The decision made for this turn travels with every delegated task.
            group = replace(group, tasks=[replace(task, metadata={
                **task.metadata, "owner_details_allowed": owner_details_allowed}) for task in group.tasks])
        group = _apply_planner_timeout_policy(group, single_task_fast_path=single_task_fast_path)
        # Only an async foreground caller can wait for the final response.
        # Sync surfaces need a cancellable background dispatch and a receipt.
        if single_task_fast_path and len(group.tasks) == 1 and _admission is None:
            reply = await asyncio.to_thread(
                self.run_turn,
                conversation_id=conversation_id,
                principal_id=principal_id,
                user_message=group.tasks[0].description,
                conversation_history=[],
                tool_registry=tool_registry,
                policy_store=policy_store,
                approval_store=approval_store,
            )
            return DispatchResult(
                group_id=group.group_id,
                acknowledgment=reply.final_text or "(no reply)",
                task_count=1,
                is_single_task=True,
            )

        await self._start_dispatcher(policy_store, conversation_id)
        # Planner dispatch path — build acknowledgment and spawn task runner(s).
        from nullion.turn_performance import current_turn_performance

        planner_summary = _planner_summary_from_group(group)
        planner_card = build_task_status_card(
            group.tasks,
            parallel=group.planner_metadata.get("disposition") == "parallel_mission",
            planner_summary=planner_summary,
            subject=user_message,
            default_status=TaskStatus.PENDING,
            include_next_request_hint=True,
        )
        acknowledgment = planner_card.render_text()
        task_status_detail = format_task_status_activity_detail(
            group.tasks,
            status_lines={
                task.task_id: format_task_status_line(task, status=TaskStatus.PENDING) for task in group.tasks
            },
        )

        accepted = DispatchResult(
            group_id=group.group_id,
            acknowledgment=acknowledgment,
            task_count=len(group.tasks),
            is_single_task=len(group.tasks) == 1,
            planner_summary=planner_summary,
            planner_metadata=dict(getattr(group, "planner_metadata", {}) or {}),
            task_titles=[task.title for task in group.tasks],
            task_status_detail=task_status_detail,
            planner_card=asdict(planner_card),
        )
        if _admission is not None:
            if not _admission.set_running_or_notify_cancel():
                raise asyncio.CancelledError
            _admission.set_result(accepted)
        if measurement := current_turn_performance():
            self._result_aggregator.track_performance(group.group_id, measurement)
        await self._task_registry.add_group(group)
        for task in group.tasks:
            self._record_dispatch_task_run_pending(policy_store, task)
        self._checkpoint_dispatch_state()

        runner = MiniAgentRunner()
        status_delivered = await self._emit_supervised_status(
            group.conversation_id,
            acknowledgment,
            planner_card=planner_card,
            is_status=True,
            group_id=group.group_id,
            status_kind="task_summary",
        )
        for task in group.tasks:
            if task.status == TaskStatus.QUEUED:
                self._spawn_runner_task(
                    task,
                    runner=runner,
                    group=group,
                    tool_registry=tool_registry,
                    policy_store=policy_store,
                    approval_store=approval_store,
                    name=f"task-{task.task_id}",
                )
        supervisor_task = asyncio.create_task(
            self._supervise_dispatch_group(group.group_id, policy_store=policy_store),
            name=f"supervise-{group.group_id}",
        )
        self._supervisor_tasks.add(supervisor_task)

        return replace(accepted, status_delivered=status_delivered)

    async def _start_dispatcher(self, policy_store, conversation_id):
        from nullion.context_bus import ContextBus
        from nullion.result_aggregator import ResultAggregator
        from nullion.task_queue import TaskRegistry
        from nullion.warm_pool import WarmAgentPool

        self._dispatch_policy_store = policy_store

        # Lazy init.
        if self._task_registry is None:
            self._task_registry = TaskRegistry()
        if self._context_bus is None:
            self._context_bus = ContextBus()
        if self._progress_queue is None:
            self._progress_queue = asyncio.Queue(maxsize=500)
        if self._deliver_fn is None:
            self._deliver_fn = lambda conv_id, text, **kw: None
        if self._result_aggregator is None:
            self._result_aggregator = ResultAggregator(
                deliver_fn=self._deliver_fn,
                task_registry=self._task_registry,
                model_client=self._model_client,
                outbox_path=getattr(policy_store, "checkpoint_path", None)
                or getattr(getattr(policy_store, "store", policy_store), "_memory_checkpoint_path", None),
            )
            # Each adapter owns recovery only for its typed conversation surface.
            self._result_aggregator._recovery_surfaces = (conversation_id.partition(":")[0],)
        if self._aggregator_task is None or self._aggregator_task.done():
            self._aggregator_task = asyncio.create_task(
                self._result_aggregator.run(self._progress_queue),
                name="result-aggregator",
            )
        if self._supervisor_tasks is None:
            self._supervisor_tasks = set()
        if self._runner_tasks_by_group is None:
            self._runner_tasks_by_group = {}
        runner_limit = _mini_agent_runner_concurrency_limit()
        if self._runner_semaphore is None:
            self._runner_semaphore = asyncio.Semaphore(runner_limit)
        if self._pool is None:
            self._pool = WarmAgentPool(
                min_size=min(2, runner_limit), max_size=max(2, runner_limit), shared_client=self._model_client
            )

        await self._pool.start()

    async def _run_task(
        self,
        task: Any,
        *,
        runner: Any,
        group: Any,
        tool_registry: ToolRegistry,
        policy_store: Any,
        approval_store: Any,
        suspension: SuspendedTurn | None = None,
    ) -> None:
        from contextlib import nullcontext

        async with self._runner_semaphore or nullcontext():
            await self._run_task_inner(
                task,
                runner=runner,
                group=group,
                tool_registry=tool_registry,
                policy_store=policy_store,
                approval_store=approval_store,
                suspension=suspension,
            )

    async def _run_task_inner(
        self,
        task: Any,
        *,
        runner: Any,
        group: Any,
        tool_registry: ToolRegistry,
        policy_store: Any,
        approval_store: Any,
        suspension: SuspendedTurn | None = None,
    ) -> None:
        from nullion.mini_agent_runner import MiniAgentConfig, ProgressUpdate
        from nullion.task_queue import TaskResult, TaskStatus
        agent = None
        agent_id = task.agent_id or "mini-agent"
        result: TaskResult | None = None
        from nullion.task_queue import TaskDependencies

        task = self._task_registry.get_task(task.task_id)
        if task is None or task.status is not TaskStatus.QUEUED:
            return
        planner_group = self._task_registry.get_group(task.group_id)
        if planner_group is None:
            return
        if task.dependencies and TaskDependencies(planner_group.tasks).incomplete(task.task_id):
            await self._task_registry.update_task(
                task.task_id,
                expected_status=TaskStatus.QUEUED,
                status=TaskStatus.BLOCKED,
                started_at=None,
                agent_id=None,
            )
            self._checkpoint_dispatch_state()
            return
        expected = TaskStatus.QUEUED
        try:
            uses_planner_budget = _group_uses_planner_budget(planner_group)
            config_overrides: dict[str, Any] = {}
            if uses_planner_budget:
                config_overrides["max_iterations"] = _planner_task_max_iterations()
                config_overrides["max_continuations"] = _planner_task_max_continuations()
            agent = await self._pool.acquire(preferred_tools=task.allowed_tools, task_id=task.task_id)
            agent_id = str(task.agent_id or agent.agent_id)
            task_metadata = getattr(task, "metadata", None)
            task_metadata = task_metadata if isinstance(task_metadata, dict) else {}
            can_request_user_input = not bool(
                task_metadata.get("no_user_input_requests") or task_metadata.get("scheduled_task_run")
            )
            context_in = _context_input_for_task(task, planner_group, self._context_bus)
            config = MiniAgentConfig(
                approved_suspension=suspension
                if suspension and (suspension.resume_token or {}).get("reason") == "approval_required"
                else None,
                agent_id=agent_id,
                task=task,
                context_in=context_in,
                timeout_s=_effective_task_timeout_seconds(task, planner_group),
                can_request_user_input=can_request_user_input,
                has_dependent_consumer=any(
                    task.task_id in (getattr(consumer, "dependencies", ()) or ())
                    for consumer in getattr(planner_group, "tasks", ())
                ),
                **config_overrides,
            )
            admitted = self._admitted_pauses.get(task.task_id)
            if admitted is not None and not await admitted.acquire(self._task_registry):
                return
            running = await self._task_registry.update_task(
                task.task_id,
                expected_status=TaskStatus.QUEUED,
                status=TaskStatus.RUNNING,
                started_at=datetime.now(UTC),
                agent_id=agent_id,
            )
            if running is None or running.status != TaskStatus.RUNNING:
                return
            expected = TaskStatus.RUNNING
            self._transition_dispatch_task_run(policy_store, task, MiniAgentRunStatus.RUNNING)
            self._checkpoint_dispatch_state()
            if self._progress_queue is not None:
                await self._progress_queue.put(
                    ProgressUpdate(
                        agent_id=agent.agent_id,
                        task_id=task.task_id,
                        group_id=task.group_id,
                        kind="task_started",
                    )
                )
            run_coro = runner.run(
                config,
                anthropic_client=self.model_client,
                tool_registry=tool_registry,
                policy_store=policy_store,
                approval_store=approval_store,
                context_bus=self._context_bus,
                progress_queue=self._progress_queue,
            )
            if _task_is_scheduled_background_run(task):
                result = await run_coro
            else:
                timeout_seconds = max(0.1, float(config.timeout_s or 180.0))
                timeout_grace = min(30.0, max(0.05, timeout_seconds * 0.1))
                try:
                    result = await asyncio.wait_for(run_coro, timeout=timeout_seconds + timeout_grace)
                except asyncio.TimeoutError:
                    result = TaskResult(
                        task_id=task.task_id,
                        status="failure",
                        error=f"Timed out after {timeout_seconds + timeout_grace:g}s without reaching a terminal state.",
                    )
        except asyncio.CancelledError:
            if expected == TaskStatus.QUEUED and suspension:
                # Dispatcher shutdown before execution. Explicit cancellation
                # retires its own checkpoint in cancel_task/cancel_group.
                raise
            result = TaskResult(task_id=task.task_id, status="cancelled", error="Cancelled by user.")
        except Exception as exc:
            logger.warning("Mini-agent task %s failed before completion: %s", task.task_id, exc, exc_info=True)
            result = TaskResult(task_id=task.task_id, status="failure", error=str(exc) or exc.__class__.__name__)
        finally:
            if agent is not None:
                self._pool.release(agent)

        receipts = getattr(getattr(result, "verified_turn_result", None), "tool_results", ())
        if getattr(result, "artifact_digests", None) is None:
            result = await asyncio.to_thread(_bind_task_files, task, result)
        # A stopped or superseded runner no longer owns this task.
        final_status, mini_status, progress_kind = _task_disposition(result)
        if final_status == TaskStatus.WAITING_INPUT and result.resume_token:
            from uuid import uuid4

            result = replace(result, resume_token={**result.resume_token, "suspension_id": uuid4().hex})
        current_task_record = await self._task_registry.update_task(
            task.task_id,
            expected_status=expected,
            status=final_status,
            completed_at=datetime.now(UTC),
            result=result,
        )
        if current_task_record is None or current_task_record.status is not final_status:
            return
        if final_status == TaskStatus.COMPLETE:
            _publish_task_result_context(self._context_bus, task, result, agent_id=agent_id)
        _store_delegated_pause_suspended_turn(
            policy_store,
            approval_store,
            task=task,
            result=result,
            agent_id=agent_id,
            receipts=receipts,
            resumed=suspension,
        )
        self._transition_dispatch_task_run(
            policy_store,
            task,
            mini_status,
            result_summary=result.output or result.error,
        )
        store = _delegated_pause_store(policy_store, approval_store)
        if any(t.status == TaskStatus.WAITING_INPUT for t in planner_group.tasks):
            await asyncio.to_thread(_checkpoint_waiters, store, planner_group)
        if suspension and store:
            if final_status != TaskStatus.WAITING_INPUT:
                from nullion.approval_resume import retire_delegated_siblings

                retire_delegated_siblings(store, suspension)
            store.remove_suspended_turn(suspension.approval_id, expected=suspension)
        self._checkpoint_dispatch_state()
        if self._progress_queue is not None:
            token = result.resume_token or {}
            message = result.output or result.error
            data = None
            if progress_kind == "input_needed":
                message = token.get("question") or message
                data = {"options": token.get("options") or [], "suspension_id": token.get("suspension_id")}
            elif progress_kind == "approval_needed":
                data = {
                    "approval_id": token.get("approval_id"),
                    "suspension_id": token.get("suspension_id"),
                    "resume_supported": True,
                }
            await self._progress_queue.put(
                ProgressUpdate(
                    agent_id=agent_id,
                    task_id=task.task_id,
                    group_id=task.group_id,
                    kind=progress_kind,
                    message=message,
                    data=data,
                )
            )

        # Unblock dependents.
        for dep_task in self._task_registry.ready_tasks_for_group(task.group_id):
            queued = await self._task_registry.update_task(
                dep_task.task_id, expected_status=TaskStatus.BLOCKED, status=TaskStatus.QUEUED
            )
            if queued is None:
                continue
            self._checkpoint_dispatch_state()
            self._spawn_runner_task(
                queued,
                runner=runner,
                group=group,
                tool_registry=tool_registry,
                policy_store=policy_store,
                approval_store=approval_store,
                name=f"task-{dep_task.task_id}",
            )

        await self._finalize_terminal_dispatch_group(task.group_id)

    async def _locate_waiter(self, task_id, suspension, policy_store):
        from nullion.task_queue import TaskStatus

        task = self._task_registry.get_task(task_id) if self._task_registry else None
        restored = False
        if suspension is not None:
            if suspension.task_id != task_id or (
                self._delivery_surface and suspension.conversation_id.partition(":")[0] != self._delivery_surface
            ):
                return None, None, False
            if task is None:
                saved = _restorable_group(policy_store, suspension)
                if not saved or self._deliver_fn is None:
                    return None, None, False
                await self._start_dispatcher(policy_store, saved.conversation_id)
                if not self._task_registry.get_group(saved.group_id):
                    await self._task_registry.add_group(saved)
                    for finished in saved.tasks:
                        if finished.status == TaskStatus.COMPLETE:
                            _publish_task_result_context(
                                self._context_bus, finished, finished.result, agent_id=finished.agent_id
                            )
                    restored = True
                task = self._task_registry.get_task(task_id)
            if (
                not task
                or task.group_id != suspension.group_id
                or task.conversation_id != suspension.conversation_id
            ):
                return None, None, False
        if task is None or task.status is not TaskStatus.WAITING_INPUT:
            return None, None, False
        group = self._task_registry.get_group(task.group_id)
        if group is None or (
            suspension
            and (
                suspension.resume_token != getattr(task.result, "resume_token", None)
                or policy_store.get_suspended_turn(suspension.approval_id) != suspension
            )
        ):
            return None, None, False
        return task, group, restored

    async def resume_paused_task(
        self,
        *,
        task_id: str,
        tool_registry: ToolRegistry,
        policy_store: Any,
        approval_store: Any,
        user_response: str | None = None,
        suspension_id: str | None = None,
        suspension: SuspendedTurn | None = None,
        approval_claim=None,
        _admission: Any = None,
    ) -> Any | None:
        """Resume a delegated task that paused for approval or user input.

        Approval resumes only the reviewed invocation. A clarification adds
        the selected option to the scoped input before planning can continue.
        """
        from copy import deepcopy
        from nullion.mini_agent_runner import MiniAgentRunner

        task, group, restored = await self._locate_waiter(task_id, suspension, policy_store)
        if not task:
            return None
        description = task.description
        response = str(user_response or "").strip()
        metadata = dict(getattr(task, "metadata", None) or {})
        resume_token = getattr(getattr(task, "result", None), "resume_token", None)
        if suspension_id and suspension_id != (resume_token or {}).get("suspension_id"):
            return None
        if (resume_token or {}).get("reason") == "approval_required":
            if (
                approval_claim is None
                or response
                or not suspension
                or not suspension.pending_tool_calls
                or resume_token.get("approval_id") != suspension.approval_id
            ):
                return None
        elif approval_claim is not None:
            return None
        if isinstance(resume_token, dict):
            thread_id = str(resume_token.get("thread_id") or "").strip()
            if thread_id:
                metadata["deep_agent_thread_id"] = thread_id
            token_agent_id = str(resume_token.get("agent_id") or "").strip()
            if token_agent_id and not task.agent_id:
                task = replace(task, agent_id=token_agent_id)
        if response:
            from nullion.turn_dispatch_choices import recorded_choice_label

            if response.isdecimal() and len(response) <= 2 and isinstance(resume_token, dict):
                label = recorded_choice_label({"numbered_choices": resume_token.get("options")}, int(response))
                if label:
                    response = label
            description = f"{description}\n\nUser response for paused task: {response}"
        if self._runner_task_active_for_task(task.group_id, task_id) or group.cancel_requested:
            return None
        if _admission is not None and not _admission.set_running_or_notify_cancel():
            return None
        # Reserve the local worker now. The durable claim is taken only
        # when that worker holds both a concurrency slot and a pool agent.
        snapshot = deepcopy(suspension)
        claimed = await self._task_registry.claim_paused_task(
            task_id,
            expected_result=task.result,
            description=description,
            metadata=metadata,
            agent_id=task.agent_id,
        )
        if claimed is None:
            return None
        if snapshot:
            self._admitted_pauses[task_id] = _QueuedContinuation(snapshot, task.result, approval_claim)
        if restored:
            supervisor = asyncio.create_task(
                self._supervise_dispatch_group(group.group_id, policy_store=policy_store),
                name=f"supervise-{group.group_id}",
            )
            self._supervisor_tasks.add(supervisor)
        self._checkpoint_dispatch_state()
        runner = self._spawn_runner_task(
            claimed,
            suspension=snapshot,
            runner=MiniAgentRunner(),
            group=group,
            tool_registry=tool_registry,
            policy_store=policy_store,
            approval_store=approval_store,
            name=f"resume-task-{task_id}",
        )
        if _admission is not None:
            _admission.set_result(True)
        try:
            await runner
        except asyncio.CancelledError:
            if not runner.cancelled():
                raise
        finally:
            self._admitted_pauses.pop(task_id, None)
        updated = self._task_registry.get_task(task_id)
        return getattr(updated, "result", None)

    def resuming_pause(self, held: SuspendedTurn) -> bool:
        admitted = self._admitted_pauses.get(held.task_id)
        return bool(
            admitted
            and admitted.suspension.approval_id == held.approval_id
            and admitted.suspension.conversation_id == held.conversation_id
            and admitted.suspension.group_id == held.group_id
            and admitted.suspension.resume_token == held.resume_token
        )

    def resume_paused_task_background_sync(
        self,
        *,
        task_id: str,
        tool_registry: ToolRegistry,
        policy_store: Any,
        approval_store: Any,
        user_response: str | None = None,
        suspension_id: str | None = None,
        suspension: SuspendedTurn | None = None,
        approval_claim=None,
    ) -> bool:
        from concurrent.futures import FIRST_COMPLETED, Future, wait

        admission = Future()
        loop = self._ensure_dispatcher_loop()
        future = asyncio.run_coroutine_threadsafe(
            self.resume_paused_task(
                task_id=task_id,
                tool_registry=tool_registry,
                policy_store=policy_store,
                approval_store=approval_store,
                user_response=user_response,
                suspension_id=suspension_id,
                suspension=suspension,
                approval_claim=approval_claim,
                _admission=admission,
            ),
            loop,
        )
        done, _ = wait((admission, future), timeout=2.0, return_when=FIRST_COMPLETED)
        if not done:
            if admission.cancel():
                future.cancel()
                return False
            wait((admission, future), return_when=FIRST_COMPLETED)
        if admission.done():
            return admission.result()
        future.result()
        return False

    def get_status(
        self,
        *,
        conversation_id: str | None = None,
        group_id: str | None = None,
    ) -> list[Any]:
        if self._task_registry is None:
            return []
        if group_id:
            return self._task_registry.list_by_group(group_id)
        if conversation_id:
            return self._task_registry.list_by_conversation(conversation_id)
        return list(getattr(self._task_registry, "_tasks", {}).values())

    def live_dispatch_group_ids(self) -> set[str]:
        """Return groups with an actual in-process runner task still alive."""
        if not self._runner_tasks_by_group:
            return set()
        return {
            group_id
            for group_id, tasks in self._runner_tasks_by_group.items()
            if any(not task.done() for task in tasks.values())
        }

    async def cancel_task(self, task_id: str) -> bool:
        if self._task_registry is None:
            return False
        task = self._task_registry.get_task(task_id)
        if task is None:
            return False
        runner = (self._runner_tasks_by_group or {}).get(task.group_id, {}).get(task_id)
        loop = runner.get_loop() if runner is not None else self._dispatcher_loop
        if loop is not None and loop.is_running() and loop is not asyncio.get_running_loop():
            return await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(self.cancel_task(task_id), loop))
        previous = task.result
        if not await self._task_registry.cancel_task(task_id):
            return False
        self._discard_cancelled_pause(task, previous)
        if runner is not None and not runner.done():
            runner.cancel()
        self._transition_dispatch_task_run(
            self._dispatch_policy_store, task, MiniAgentRunStatus.CANCELLED, result_summary="Cancelled by user."
        )
        await self._publish_cancellation(task)
        return True

    def _discard_cancelled_pause(self, task, previous):
        admitted = self._admitted_pauses.get(task.task_id)
        held = admitted.suspension if admitted else None
        token = getattr(previous, "resume_token", None) or getattr(held, "resume_token", None)
        store = self._dispatch_policy_store
        if not token or not hasattr(store, "get_suspended_turn"):
            return
        key = token.get("approval_id") or f"task:{task.task_id}"
        paused = store.get_suspended_turn(key)
        if (
            paused
            and paused.task_id == task.task_id
            and paused.group_id == task.group_id
            and paused.conversation_id == task.conversation_id
            and paused.resume_token == token
        ):
            from nullion.approval_resume import cancel_delegated_approval

            cancel_delegated_approval(store, paused)
            store.remove_suspended_turn(key, expected=paused)

    async def _publish_cancellation(self, task):
        from nullion.mini_agent_runner import ProgressUpdate

        self._checkpoint_dispatch_state()
        if self._progress_queue is not None:
            await self._progress_queue.put(
                ProgressUpdate(
                    agent_id=task.agent_id or "supervisor",
                    task_id=task.task_id,
                    group_id=task.group_id,
                    kind="task_cancelled",
                    message="Cancelled by user.",
                )
            )
        await self._finalize_terminal_dispatch_group(task.group_id)

    async def cancel_group(self, group_id: str) -> int:
        if self._task_registry is None:
            return 0
        loop = self._dispatcher_loop
        if loop is not None and loop.is_running() and loop is not asyncio.get_running_loop():
            return await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(self.cancel_group(group_id), loop))
        group = self._task_registry.get_group(group_id)
        cancellable_tasks = [
            task
            for task in (group.tasks if group is not None else self._task_registry.list_by_group(group_id))
            if not task.is_terminal()
        ]
        previous = {task.task_id: task.result for task in cancellable_tasks}
        count = await self._task_registry.cancel_group(group_id)
        policy_store = self._dispatch_policy_store
        for task in cancellable_tasks:
            self._discard_cancelled_pause(task, previous[task.task_id])
            self._transition_dispatch_task_run(
                policy_store,
                task,
                MiniAgentRunStatus.CANCELLED,
                result_summary="Cancelled by user.",
            )
        if self._runner_tasks_by_group is not None:
            for runner_task in list(self._runner_tasks_by_group.get(group_id, {}).values()):
                if not runner_task.done():
                    runner_task.cancel()
        if self._supervisor_tasks is not None:
            for supervisor_task in list(self._supervisor_tasks):
                if not supervisor_task.done() and supervisor_task.get_name() == f"supervise-{group_id}":
                    supervisor_task.cancel()
        if cancellable_tasks:
            await self._publish_cancellation(cancellable_tasks[0])
        return count

    async def cancel_conversation(self, conversation_id: str) -> int:
        if self._task_registry is None:
            return 0
        group_ids = {task.group_id for task in self._task_registry.list_by_conversation(conversation_id)}
        cancelled = 0
        for group_id in sorted(group_ids):
            cancelled += await self.cancel_group(group_id)
        return cancelled

    def cancel_conversation_sync(self, conversation_id: str, *, timeout_s: float = 3.0) -> int:
        loop = self._dispatcher_loop
        if loop is not None and loop.is_running():
            future = asyncio.run_coroutine_threadsafe(self.cancel_conversation(conversation_id), loop)
            return int(future.result(timeout=timeout_s) or 0)
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return int(asyncio.run(self.cancel_conversation(conversation_id)) or 0)
        return 0

    async def shutdown_dispatcher(self) -> None:
        if self._runner_tasks_by_group:
            runner_tasks = [
                task
                for tasks in self._runner_tasks_by_group.values()
                for task in tasks.values()
                if not task.done()
            ]
            for task in runner_tasks:
                task.cancel()
            if runner_tasks:
                await asyncio.gather(*runner_tasks, return_exceptions=True)
            self._runner_tasks_by_group.clear()
        if self._supervisor_tasks:
            for task in list(self._supervisor_tasks):
                if not task.done():
                    task.cancel()
            await asyncio.gather(*self._supervisor_tasks, return_exceptions=True)
            self._supervisor_tasks.clear()
        if self._aggregator_task and not self._aggregator_task.done():
            self._aggregator_task.cancel()
            try:
                await self._aggregator_task
            except asyncio.CancelledError:
                pass
        if self._pool is not None:
            await self._pool.stop()
