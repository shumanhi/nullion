"""Invariant tests for admission, cancellation, dependency and delivery ownership."""

from __future__ import annotations

import asyncio
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest
from hypothesis import given, settings, strategies as st

from nullion.agent_orchestrator import AgentOrchestrator
from nullion.agent_turn.dispatch import _task_disposition
from nullion.delivery_outbox import DeliveryOutbox
from nullion.mini_agent_runner import ProgressUpdate
from nullion.result_aggregator import ResultAggregator
from nullion.task_queue import (
    TaskDependencies,
    TaskGroup,
    TaskPriority,
    TaskRecord,
    TaskRegistry,
    TaskResult,
    TaskStatus,
    terminal_partial_result,
)
from nullion.tools import ToolRegistry


def task(name, *, status=TaskStatus.COMPLETE, deps=(), result=None, metadata=None):
    return TaskRecord(
        name,
        "group",
        "web:一",
        "web:一",
        name,
        "計算",
        status,
        TaskPriority.NORMAL,
        [],
        list(deps),
        result=result or TaskResult(name, "success", "値 21"),
        metadata=metadata or {},
    )


@given(
    st.integers(1, 10),
    st.sampled_from(("cancel", "fail", "missing", "pending", "cycle", "success", "self")),
    st.booleans(),
)
def test_publication_dependencies_do_not_turn_incomplete_work_into_success(depth, case, publication):
    root = task("source")
    if case == "cancel":
        root.status = TaskStatus.CANCELLED
    if case == "fail":
        root.status = TaskStatus.FAILED
    if case == "pending":
        root.result = None
    chain = [root]
    for i in range(depth):
        parent = chain[-1].task_id
        chain.append(
            task(
                str(i),
                deps=() if publication else [parent],
                metadata={"publication_dependency_ids": [parent]} if publication else None,
            )
        )
    last = chain[-1].task_id
    if case == "cycle":
        root.dependencies.append(last)
    if case == "self":
        chain[-1].dependencies.append(last)
    if case == "missing":
        chain.pop(0)
    deps = TaskDependencies(chain, publication=True)
    assert deps.ready(last) == (case == "success")
    assert not deps.ready(last, blocked_ids={"source"})
    assert deps.cancelled(last) == (case == "cancel")
    if case in {"cancel", "fail"}:
        for node in chain[1:-1]:
            node.status = TaskStatus.BLOCKED
        assert deps.failed_roots(last) == ["source"]
        if depth > 1:
            chain[1].status = TaskStatus.COMPLETE
            assert deps.failed_roots(last) == []


@given(
    st.sampled_from(["成功", "Waiting for user input: pick a file", "تقرير جزئي", "準備完了", None]),
    st.sampled_from(["user_input", "approval_required", None]),
    st.sampled_from([True, False, None]),
)
def test_only_the_structured_state_distinguishes_finished_partial_from_pause(output, reason, fulfilled):
    result = TaskResult(
        "task",
        "partial",
        output,
        resume_token={"reason": reason} if reason else {},
        report_presentation={"fulfillment_satisfied": fulfilled},
    )
    terminal = reason is None and fulfilled is False
    assert terminal_partial_result(result) == terminal
    state, _, kind = _task_disposition(result)
    assert state == (TaskStatus.FAILED if terminal else TaskStatus.WAITING_INPUT)
    assert kind == ("task_failed" if terminal else "input_needed" if reason == "user_input" else "approval_needed")


@pytest.mark.asyncio
@given(st.integers(2, 8), st.booleans())
async def test_competing_resumes_claim_the_same_pause_only_once(count, cancel):
    registry = TaskRegistry()
    row = task(
        "step",
        status=TaskStatus.WAITING_INPUT,
        result=TaskResult("step", "partial", resume_token={"reason": "user_input"}),
    )
    await registry.add_group(TaskGroup("group", "web:一", "π", tasks=[row]))
    if cancel:
        await registry.update_task("step", status=TaskStatus.CANCELLED)
    winners = await asyncio.gather(
        *(registry.claim_paused_task("step", expected_result=row.result) for _ in range(count))
    )
    assert sum(winner is not None for winner in winners) == (0 if cancel else 1)
    if cancel:
        await registry.update_task(
            "step", status=TaskStatus.COMPLETE, result=TaskResult("step", "success", "unowned")
        )
        assert registry.get_task("step").status == TaskStatus.CANCELLED
    else:
        assert registry.get_task("step").status == TaskStatus.QUEUED
        other = replace(row.result, output="次")
        await registry.update_task("step", status=TaskStatus.WAITING_INPUT, result=other)
        assert await registry.claim_paused_task("step", expected_result=row.result) is None
        assert registry.get_task("step").result is other


@pytest.mark.asyncio
@given(
    st.sampled_from(
        [
            "timeout",
            "newer",
            "refused",
            "cancelled",
            "accepted",
            "absent",
            "other",
            "stale",
            "invalid",
            "missing_call",
        ]
    )
)
async def test_unadmitted_resume_can_never_consume_an_approval(mode):
    from nullion.runtime_store import RuntimeStore
    from nullion.suspended_turns import SuspendedTurn

    store = RuntimeStore()
    agent = AgentOrchestrator(model_client=None)
    registry = agent._task_registry = TaskRegistry()
    row = task(
        "step",
        status=TaskStatus.WAITING_INPUT,
        result=TaskResult(
            "step",
            "partial",
            resume_token={"reason": "approval_required", "suspension_id": "v2", "approval_id": "k"},
        ),
    )
    group = TaskGroup("group", "web:一", "工作", tasks=[row])
    await registry.add_group(group)
    held = SuspendedTurn(
        "changed" if mode == "invalid" else "k",
        "web:二" if mode == "other" else row.conversation_id,
        None,
        row.description,
        None,
        None,
        row.created_at,
        task_id=row.task_id,
        group_id=row.group_id,
        resume_token=row.result.resume_token,
        pending_tool_calls=[] if mode == "missing_call" else [{"tool_use_id": "a"}],
    )
    if mode != "absent":
        store.add_suspended_turn(replace(held, resume_token={}) if mode == "stale" else held)
    group.cancel_requested = mode == "cancelled"
    gate = Future()
    if mode == "timeout":
        gate.cancel()
    claims, runs = [], []

    def claim():
        claims.append("approved")
        return mode != "refused"

    async def worker(record, **kw):
        assert not claims
        if await agent._admitted_pauses[record.task_id].acquire(registry):
            runs.append(record.task_id)

    agent._run_task = worker
    await agent.resume_paused_task(
        task_id="step",
        tool_registry=ToolRegistry(),
        policy_store=store,
        approval_store=store,
        suspension=held,
        _admission=gate,
        suspension_id="v1" if mode == "newer" else "v2",
        approval_claim=claim,
    )
    assert len(claims) == int(mode in {"accepted", "refused"})
    assert runs == (["step"] if mode == "accepted" else [])
    assert registry.get_task("step").status == (
        TaskStatus.QUEUED if mode == "accepted" else TaskStatus.WAITING_INPUT
    )


@pytest.mark.asyncio
@given(
    st.sampled_from(("選択 ", "خيارات", "选一下")),
    st.booleans(),
    st.sampled_from(("approval_needed", "input_needed")),
)
async def test_questions_dedupe_after_delivery_for_the_current_pause_only(question, first_fails, kind):
    wire = []

    async def deliver(_, text, **kwargs):
        if kwargs.get("is_question") or kwargs.get("status_kind") == "approval_needed":
            wire.append(text)
            return not (first_fails and len(wire) == 1)
        return True

    row = task(
        "step",
        status=TaskStatus.WAITING_INPUT,
        result=TaskResult("step", "partial", resume_token={"reason": "user_input", "suspension_id": "p1"}),
    )
    registry = TaskRegistry()
    await registry.add_group(TaskGroup("group", "web:一", "作業", tasks=[row]))
    service = ResultAggregator(deliver_fn=deliver, task_registry=registry, min_progress_interval_s=0)
    first = ProgressUpdate(
        agent_id="a",
        task_id="step",
        group_id="group",
        kind=kind,
        message=question,
        data={"suspension_id": "p1", "options": ["Pomme", "Poire"]},
    )
    for _ in range(3):
        await service._handle(first)
    assert len(wire) == 1 + int(first_fails)
    if kind == "approval_needed":
        assert wire[-1] == question
    else:
        assert "1. Pomme" in wire[-1] and "2. Poire" in wire[-1]
    row.result.resume_token["suspension_id"] = "p2"
    await service._handle(first)
    await service._handle(replace(first, data={**first.data, "suspension_id": "p2"}))
    assert len(wire) == 2 + int(first_fails)
    assert wire[-1] == wire[0]


@settings(max_examples=20)
@given(
    st.integers(0, 5),
    st.booleans(),
    st.booleans(),
    st.sampled_from(["pending", "failed", "unknown", "partial", "delivered"]),
)
def test_stale_finalization_and_due_polling_share_one_delivery_schedule(attempts, due, disk, status):
    actions = []

    async def deliver(*args, **kwargs):
        actions.append(args)
        return True

    with TemporaryDirectory() as folder:
        box = DeliveryOutbox(Path(folder) / "delivery.db" if disk else None, index_pending=True)
        aggregator = ResultAggregator(deliver_fn=deliver, task_registry=TaskRegistry())
        aggregator._outbox = box
        box.put(
            "g",
            {
                "conversation_id": "web:一",
                "status": status,
                "attempts": attempts,
                "retry_at": 0 if due else 1e13,
                "delivered_artifacts": [],
                "artifacts": [],
                "text_delivered": False,
                "summary": "確認 9",
                "work_complete": True,
            },
        )
        eligible = due and attempts < 3 and status in ("pending", "failed")
        assert box.due(surfaces=("web",)) == (["g"] if eligible else [])
        assert not box.due(surfaces=("telegram",))

        async def finalize():
            await asyncio.gather(*(aggregator._deliver_outbox("g") for _ in range(3)))

        asyncio.run(finalize())
        assert len(actions) == int(eligible)
        assert box.get("g")["attempts"] == attempts + int(eligible)


def test_sync_adapters_start_one_dispatcher_and_release_its_loop():
    agent = AgentOrchestrator(model_client=None)
    try:
        with ThreadPoolExecutor(max_workers=8) as workers:
            loops = list(workers.map(lambda _: agent._ensure_dispatcher_loop(), range(24)))
        assert len(set(loops)) == 1 and loops[0].is_running()
        thread = agent._dispatcher_thread
    finally:
        agent.shutdown_dispatcher_sync()
    thread.join(timeout=2)
    assert not thread.is_alive() and loops[0].is_closed()


@pytest.mark.asyncio
@settings(max_examples=12, deadline=None)
@given(st.integers(2, 6), st.booleans(), st.booleans(), st.sampled_from(("missing", "self", "cycle", "failed")))
async def test_supervisor_cannot_launch_a_writer_around_a_broken_dependency(depth, cancelled, scheduled, reason):
    registry = TaskRegistry()
    root = task("首", status=TaskStatus.CANCELLED if cancelled else TaskStatus.FAILED)
    rows = [root]
    for i in range(depth):
        row = task(
            f"表{i}",
            status=TaskStatus.BLOCKED,
            deps=[rows[-1].task_id],
            metadata={
                "artifact_role": "produce",
                "required_artifact_kind": "xlsx",
                "requires_artifact_delivery": True,
                "scheduled_task_run": scheduled,
            },
        )
        row.result = None
        rows.append(row)
    if reason != "failed":
        rows[1].dependencies = [{"missing": "unknown", "cycle": rows[2].task_id, "self": rows[1].task_id}[reason]]
    independent = task("独立")
    await registry.add_group(TaskGroup("group", "web:一", "工作", tasks=[*rows, independent]))
    orchestrator = AgentOrchestrator(model_client=object())
    orchestrator._task_registry = registry
    orchestrator._supervision_interval_seconds = lambda: 0
    await asyncio.wait_for(orchestrator._supervise_dispatch_group("group", policy_store=None), 1)
    assert independent.status is TaskStatus.COMPLETE
    assert root.status is (TaskStatus.CANCELLED if cancelled else TaskStatus.FAILED)
    for i, original in enumerate(rows[1:]):
        current = registry.get_task(original.task_id)
        assert current.status is TaskStatus.FAILED
        assert current.dependencies == original.dependencies
        assert current.started_at is None and current.retry_count == 0
        assert current.result.status == "failure"


@pytest.mark.asyncio
@given(
    st.sampled_from(["task_started", "task_completed", "task_failed", "input_needed", "tool_activity", "progress"])
)
async def test_terminal_group_ignores_messages_still_in_the_queue(kind):
    registry = TaskRegistry()
    group = TaskGroup("group", "web:一", "実行", tasks=[task("項")])
    await registry.add_group(group)

    async def deliver(*args, **kwargs):
        pytest.fail("A completed group produced another delivery")

    service = ResultAggregator(deliver_fn=deliver, task_registry=registry, min_progress_interval_s=0)
    service._completed_groups.add("group")
    await service.finalize_group(group)
    await service._handle(
        ProgressUpdate(agent_id="a", task_id="項", group_id="group", kind=kind, message="値", data={})
    )
    assert not service._group_state


@pytest.mark.asyncio
@given(st.booleans(), st.booleans(), st.booleans())
async def test_cancel_consumes_only_its_own_pause(approval, newer, whole_group):
    from nullion.runtime_store import RuntimeStore
    from nullion.suspended_turns import SuspendedTurn

    store = RuntimeStore()
    registry = TaskRegistry()
    key = "approval" if approval else "task:step"
    token = {"suspension_id": "s", **({"approval_id": key} if approval else {})}
    row = task("step", status=TaskStatus.WAITING_INPUT, result=TaskResult("step", "partial", resume_token=token))
    await registry.add_group(TaskGroup("group", "web:一", "動作", tasks=[row]))
    paused = SuspendedTurn(
        key,
        row.conversation_id,
        None,
        "資料",
        None,
        None,
        row.created_at,
        task_id="step",
        group_id="group",
        resume_token=token,
    )
    current = replace(paused, resume_token={"suspension_id": "n"}) if newer else paused
    store.add_suspended_turn(current)
    orch = AgentOrchestrator(model_client=object())
    orch._task_registry = registry
    orch._dispatch_policy_store = store
    if whole_group:
        assert await orch.cancel_group("group") == 1
    else:
        assert await orch.cancel_task("step")
    assert registry.get_task("step").status == TaskStatus.CANCELLED
    assert store.get_suspended_turn(key) == (current if newer else None)
    if newer:
        store.remove_suspended_turn(key, expected=paused)
        assert store.get_suspended_turn(key) == current


@given(st.integers(2, 4), st.booleans(), st.sampled_from(["項", "مثال", "🧬"]))
@settings(max_examples=10, deadline=None)
def test_parallel_producers_keep_their_own_reader_branches(size, explicit, prefix):
    from nullion.agent_turn.planning import _expand_planner_group_tool_scopes
    from nullion.task_decomposer import DagPlan, DecomposedTask, TaskDecomposer

    tools = ["file_read", "file_write", "browser_extract_items", "file_search"]

    def node(kind, n, tool, parents):
        return DecomposedTask(
            title=prefix + kind + str(n),
            description=prefix + kind + str(n),
            tool_scope=[tool],
            priority=TaskPriority.NORMAL,
            dep_indices=parents,
            context_key_in=None,
            context_key_out=None,
            required_inputs=[],
            can_start=True,
        )

    plan = []
    for i in range(size):
        pos = len(plan)
        plan.extend(
            [
                node("α", i, tools[2], []),
                node("β", i, tools[1], [pos] if explicit else []),
                node("γ", i, tools[0], [pos + 1]),
            ]
        )
    group = TaskDecomposer(object()).decompose(
        prefix,
        group_id="group",
        conversation_id="web:一",
        principal_id="web:一",
        available_tools=tools,
        dag_plan=DagPlan(disposition="parallel_mission", tasks=plan, routing_evidence=["model_structured_plan"]),
        requires_artifact_delivery=True,
        required_artifact_kind="txt",
    )
    group = _expand_planner_group_tool_scopes(group, available_tools=tools, tool_profile_metadata=None)
    graph = TaskDependencies(group.tasks)
    assert not graph.invalid
    by_title = {row.title: row for row in group.tasks}
    for i in range(size):
        writer = by_title[f"{prefix}β{i}"]
        reader = by_title[f"{prefix}γ{i}"]
        wanted = {by_title[f"{prefix}α{n}"].task_id for n in ([i] if explicit else range(size))}
        assert set(writer.dependencies) == wanted
        assert graph.ancestors(reader.task_id) == wanted | {writer.task_id}


@pytest.mark.asyncio
@settings(deadline=None, max_examples=18)
@given(
    st.sampled_from(["approved", "rejected", "blocked", "replaced", "mismatched", "missing", "cancel"]),
    st.booleans(),
    st.booleans(),
)
async def test_published_bytes_belong_to_each_producer(skip, scheduled, reversed_order):
    from datetime import datetime, timezone
    from nullion.agent_turn.planning import _bind_task_files

    with TemporaryDirectory() as directory:
        results = []
        files = []
        data = {"required_artifact_kind": "txt", "scheduled_task_run": scheduled}
        for i in range(2):
            name = str(i)
            path = Path(directory) / f"{name}.txt"
            path.write_text(f"内容{i}")
            files.append(path.resolve())
            wrong = path.with_suffix(".csv")
            wrong.write_text("a,b\n2,3\n")
            partial = i and skip == "blocked"
            result = TaskResult(
                name,
                "partial" if partial else "success",
                output="資料可用",
                artifacts=[str(path), str(wrong)],
                report_presentation={"fulfillment_satisfied": not partial},
            )
            writer = task(
                name, status=TaskStatus.FAILED if partial else TaskStatus.COMPLETE, metadata=data, result=result
            )
            writer.result = _bind_task_files(writer, writer.result)
            assert writer.result.artifacts == [str(path.resolve())]
            check = task(f"v{i}", deps=[name], metadata={**data, "artifact_role": "verify"})
            check.result.artifacts = [str(path.resolve())]
            if i:
                if skip in {"cancel", "rejected", "blocked"}:
                    check.status = TaskStatus.CANCELLED if skip == "cancel" else TaskStatus.FAILED
                    check.started_at = None if partial else datetime.now(timezone.utc)
                    check.result = TaskResult(check.task_id, "failure", output="MEDIA:" + str(path))
                if skip == "replaced":
                    path.write_text("changed after verification")
                if skip == "missing":
                    path.unlink()
                if skip == "mismatched":
                    check.result.artifacts = [str(files[0])]
            results.extend([writer, check])
        group = TaskGroup("group", "web:一", "例", tasks=results[::-1] if reversed_order else results)
        registry = TaskRegistry()
        await registry.add_group(group)
        wire = []

        async def deliver(conv, value, **kwargs):
            if kwargs.get("is_artifact"):
                wire.append(Path(value).read_text())

        agg = ResultAggregator(deliver_fn=deliver, task_registry=registry)
        await agg.finalize_group(group)
        assert sorted(wire) == (["内容0", "内容1"] if skip in {"approved", "blocked"} else ["内容0"])
        assert group.planner_metadata["outcome_verified"] is (skip == "approved")


@given(
    st.sampled_from(["txt", "md", "json", "csv"]),
    st.sampled_from(["no", "blocked", "attempted", "missing", "external", "two", "cancelled"]),
    st.booleans(),
)
@settings(deadline=None, max_examples=32)
def test_only_completed_plain_text_can_replace_one_failed_local_write(ext, mode, companions):
    from unittest.mock import patch
    from nullion.agent_turn.planning import _expand_planner_group_tool_scopes
    from nullion.delegated_artifact_workflow import finalize_delegated_artifacts

    with TemporaryDirectory() as directory:
        source = task(
            "src", result=TaskResult("src", "success", output="資料 44", context_out={"secret": "never include"})
        )
        writer = task(
            "writer",
            status=TaskStatus.FAILED,
            deps=[source.task_id],
            metadata={"required_artifact_kind": ext},
            result=TaskResult("writer", "failure"),
        )
        writer.allowed_tools = ["file_write"]
        rows = [source, writer]
        if mode == "external":
            writer.allowed_tools.append("external_send")
        if mode == "two":
            rows.append(replace(writer, task_id="writer2"))
        if mode == "missing":
            source.status = TaskStatus.FAILED
        if mode == "cancelled":
            source.status = TaskStatus.CANCELLED
        if mode in {"blocked", "attempted"}:
            check = task(
                "v",
                deps=["writer"],
                metadata={"artifact_role": "verify"},
                status=TaskStatus.FAILED,
                result=TaskResult("v", "failure"),
            )
            check.started_at = check.created_at if mode == "attempted" else None
            rows.append(check)
        group = TaskGroup("group", "web:一", "資料", tasks=rows)
        if companions:
            group = _expand_planner_group_tool_scopes(
                group, available_tools=["file_write", "file_read", "file_search"], tool_profile_metadata=None
            )
        path = Path(directory) / ("result." + ext)
        mod = "nullion.delegated_artifact_workflow."
        with (
            patch(mod + "artifact_root_for_principal", return_value=path.parent),
            patch(mod + "artifact_path_for_generated_workspace_file", return_value=path) as create,
        ):
            expected = ext in {"txt", "md"} and mode in {"no", "blocked"}
            saved = finalize_delegated_artifacts(group, requested_extension="." + ext)
            assert bool(saved) == expected
            assert path.exists() == expected
            if expected:
                assert "資料 44" in path.read_text() and "never include" not in path.read_text()
                path.write_text("different")
                assert not finalize_delegated_artifacts(group, requested_extension="." + ext)
            assert create.call_count == int(expected)


@settings(deadline=None, max_examples=24)
@given(
    st.sampled_from(["pdf_create", "file_write", "document_create", "render"]),
    st.booleans(),
    st.booleans(),
    st.booleans(),
    st.sampled_from(["MEDIA", "ARTIFACT"]),
)
def test_group_media_never_displaces_the_current_producer(tool, final_first, scheduled, typed, marker):
    from unittest.mock import patch
    from nullion.result_aggregator import _group_files, _strip_attached_artifact_references

    with TemporaryDirectory() as directory:
        root = Path(directory).resolve()
        fresh = root / "資料.pdf"
        older = root / "stale-reference.pdf"
        fresh.write_bytes(b"%PDF-1.4\n%today")
        older.write_bytes(b"%PDF-1.4\n%other")
        writer = task(
            "W",
            result=TaskResult("W", "success", output=f"{marker}:{fresh}", artifacts=[str(fresh)] if typed else []),
            metadata={"scheduled_task_run": scheduled},
        )
        writer.allowed_tools = [tool]
        receipt = task("R", deps=["W"], result=TaskResult("R", "success", output=f"{marker}:{older}"))
        group = TaskGroup("group", "web:一", "資料", tasks=[receipt, writer] if final_first else [writer, receipt])
        with patch("nullion.result_aggregator.artifact_root_for_principal", return_value=root):
            files, invalid = _group_files(group, TaskDependencies(group.tasks), [], ".pdf")
        assert list(files) == [str(fresh)] and not invalid
        text = "3 of 4 records and the artifact are attached. 項目 4 は未完了。"
        assert _strip_attached_artifact_references(text + f"\n{marker}:{fresh}", list(files)) == text


@settings(deadline=None)
@given(st.sampled_from(["LangGraph", "étapes", "処理"]), st.booleans(), st.booleans(), st.booleans())
def test_streaming_runs_a_graph_exactly_once_even_if_output_is_absent(name, missing, start, empty):
    from types import SimpleNamespace
    from nullion.deep_agent_runner import _invoke_agent_with_events

    class Graph:
        calls = 0

        async def astream_events(self, payload, *, config, version):
            self.calls += 1
            assert version == "v2"
            root = {"run_id": "top", "parent_ids": [], "name": name}
            if start:
                yield dict(root, event="on_chain_start")
                yield dict(root, event="on_chain_end", run_id="wrong", data={"output": {"text": "other"}})
            if not missing:
                yield dict(root, event="on_chain_end", data={"output": None if empty else {"text": name}})
            yield dict(
                root,
                event="on_chain_end",
                name="LangGraph",
                parent_ids=["top"],
                run_id="inner",
                data={"output": {"text": "child"}},
            )

        async def ainvoke(self, *_args, **_kw):
            pytest.fail("Ran a streamed side effect twice")

    graph = Graph()
    answer = asyncio.run(
        _invoke_agent_with_events(
            graph, {}, config={}, progress_queue=asyncio.Queue(), mini_agent_config=SimpleNamespace()
        )
    )
    assert answer == ({} if missing or empty else {"text": name})
    assert graph.calls == 1


def test_langgraph_stream_uses_the_named_root_and_never_reexecutes_a_nested_graph():
    from types import SimpleNamespace
    from typing_extensions import TypedDict
    from langgraph.graph import START, StateGraph
    from nullion.deep_agent_runner import _invoke_agent_with_events

    class Data(TypedDict):
        value: int

    calls = []

    def advance(state):
        calls.append(state["value"])
        return {"value": state["value"] + 1}

    child = StateGraph(Data).add_node("advance", advance).add_edge(START, "advance").compile()
    parent = StateGraph(Data).add_node("child", child).add_node("finish", advance)
    app = parent.add_edge(START, "child").add_edge("child", "finish").compile(name="外側")
    result = asyncio.run(
        _invoke_agent_with_events(
            app,
            {"value": 9},
            config={"run_name": "確認"},
            progress_queue=asyncio.Queue(),
            mini_agent_config=SimpleNamespace(),
        )
    )
    assert result == {"value": 11} and calls == [9, 10]


@settings(deadline=None)
@given(
    st.sampled_from(("complete", "denied", "error", "search", "prose", "wrong", "empty")),
    st.booleans(),
    st.booleans(),
)
def test_read_proofs_never_transfer_to_unread_files(observation, reversed_order, change_after_read):
    from nullion.deep_agent_runner import _verify_task_files
    from nullion.mini_agent_runner import MiniAgentConfig
    from nullion.result_aggregator import _group_files
    from nullion.tools import ToolResult

    with TemporaryDirectory() as directory, pytest.MonkeyPatch.context() as patch:
        root = Path(directory).resolve()
        patch.setattr("nullion.deep_agent_runner.artifact_root_for_principal", lambda principal: root)
        paths = [root / f"{n}.txt" for n in range(3)]
        for path in paths:
            path.write_text(f"資料 {path.stem}")
        a, b, other = map(str, paths)
        writer = task("w", metadata={"required_artifact_kind": "txt"})
        writer.result.artifacts = [b, a] if reversed_order else [a, b]
        check = task("v", deps=["w"], metadata={"artifact_role": "verify", "required_artifact_kind": "txt"})
        check.allowed_tools = ["file_read", "file_search"]
        observed = {"path": other if observation == "wrong" else a}
        if observation == "error":
            observed["error"] = "échec"
        if observation == "empty":
            observed = {}
        proof = ToolResult(
            "r",
            "file_search" if observation == "search" else "file_read",
            "denied" if observation == "denied" else "completed",
            observed,
        )
        report = _verify_task_files(
            MiniAgentConfig("verifier", check),
            context_in={"artifact_paths": writer.result.artifacts},
            output_text=f"確認 {a} {b}",
            tool_results=[] if observation == "prose" else [proof],
        )
        if observation != "complete":
            assert report.status == "failure" and not report.artifact_digests
            return
        assert set(report.artifact_digests) == {a}
        assert report.context_out["artifact_paths"] == [a]
        check.result = report
        if change_after_read:
            paths[0].write_text("変更")
        group = TaskGroup("group", "web:一", "資料", tasks=[writer, check])
        eligible, rejected = _group_files(group, TaskDependencies(group.tasks), [], ".txt")
        assert set(eligible) == (set() if change_after_read else {a})
        assert rejected == ({a, b} if change_after_read else {b})


@given(st.integers(2, 6), st.sampled_from(("sequential_mission", "parallel_mission")))
def test_automatic_file_checks_bind_one_named_producer(count, mode):
    from nullion.task_decomposer import DagPlan, DecomposedTask, TaskDecomposer
    from nullion.result_aggregator import _check_producers

    producers = [
        DecomposedTask(
            f"資料 {index}",
            "準備",
            ["pdf_create"],
            TaskPriority.NORMAL,
            [],
            None,
            f"data_{index}",
            metadata={"required_artifact_kind": "pdf"},
        )
        for index in range(count)
    ]
    group = TaskDecomposer(None).decompose(
        "資料",
        group_id="group",
        conversation_id="web:一",
        principal_id="web:一",
        available_tools=["pdf_create", "file_read"],
        dag_plan=DagPlan(mode, producers, routing_evidence=["model_structured_plan"]),
        requires_artifact_delivery=True,
        required_artifact_kind="pdf",
    )
    assert len(group.tasks) == 3 * count
    writers = {row.task_id for row in group.tasks[:count]}
    for index, writer in enumerate(group.tasks[:count]):
        check, receipt = group.tasks[count + 2 * index : count + 2 * index + 2]
        assert check.dependencies == [writer.task_id]
        assert receipt.dependencies == [check.task_id]
        assert check.metadata["local_artifact_step"] and receipt.metadata["local_artifact_step"]
        # Older checkpoints can also contain ordering edges to prior tasks.
        check.dependencies.extend(row.task_id for row in group.tasks[:index])
        assert _check_producers(check, TaskDependencies(group.tasks), writers) == {writer.task_id}


@given(
    st.sampled_from(["pending", "waiting_input", "running", "completed", "failed", "cancelled"]),
    st.sampled_from(["paused", "runnable", "active", "wrong", "corrupt"]),
)
def test_restart_can_restore_only_a_quiescent_matching_graph(status, phase):
    from nullion.agent_turn.dispatch import _checkpoint_waiters, _restorable_group
    from nullion.runtime_store import RuntimeStore
    from nullion.suspended_turns import SuspendedTurn
    from nullion.mini_agent_runs import MiniAgentRun, MiniAgentRunStatus

    store = RuntimeStore()
    token = {"reason": "approval_required", "suspension_id": "v", "approval_id": "a"}
    waiting = task("甲", status=TaskStatus.WAITING_INPUT, result=TaskResult("甲", "partial", resume_token=token))
    sibling = task("乙", status=TaskStatus.RUNNING if phase == "active" else TaskStatus.COMPLETE)
    child = task("丙", status=TaskStatus.BLOCKED, deps=("乙" if phase == "runnable" else "甲",))
    group = TaskGroup("group", "web:一", "計画", tasks=[waiting, sibling, child])
    store.add_suspended_turn(
        SuspendedTurn(
            "a",
            waiting.conversation_id,
            None,
            "続き",
            None,
            None,
            waiting.created_at,
            task_id=waiting.task_id,
            group_id=group.group_id,
            resume_token=token,
        )
    )
    _checkpoint_waiters(store, group)
    held = store.get_suspended_turn("a")
    assert bool(held.delegated_group) is (phase not in {"runnable", "active"})
    if phase == "corrupt":
        held = replace(held, delegated_group={"tasks": [{}]})
        store.add_suspended_turn(held)
    store.add_mini_agent_run(
        MiniAgentRun(
            child.task_id,
            "other" if phase == "wrong" else group.group_id,
            "task",
            MiniAgentRunStatus(status),
            waiting.created_at,
        )
    )
    restored = _restorable_group(store, held)
    assert bool(restored) is (phase == "paused" and status == "pending")
    if restored:
        assert [t.status for t in restored.tasks] == [t.status for t in group.tasks]
        assert restored.tasks[0].result.resume_token == token


@given(
    st.lists(st.sampled_from(("π", "一", "次", "👍")), min_size=1, unique=True),
    st.sampled_from(("completed", "failed")),
    st.booleans(),
)
def test_resume_uses_the_last_receipt_per_invocation_ordered_by_first_use(ids, final_status, has_next):
    from nullion.deep_agent_runner import _pending_approval_from_tool_results
    from nullion.execution_outcome import latest_invocation_receipts, stored_tool_results

    rows = []
    for key in ids:
        rows.append(
            dict(
                tool_name="review",
                invocation_id=key,
                status="denied",
                output={"reason": "approval_required", "approval_id": key},
            )
        )
        if not has_next or key != ids[-1]:
            rows.append(dict(tool_name="review", invocation_id=key, status=final_status, output={}))
    rows.append(dict(tool_name="other", invocation_id=ids[0], status="completed", output={}))
    results = stored_tool_results(rows)
    assert len(latest_invocation_receipts(rows)) == len(ids) + 1
    assert latest_invocation_receipts(results) == stored_tool_results(latest_invocation_receipts(rows))
    pause = _pending_approval_from_tool_results(results)
    assert (pause or {}).get("approval_id") == (ids[-1] if has_next else None)


@settings(deadline=None, max_examples=48)
@given(
    st.sampled_from(["web", "telegram", "slack", "discord"]),
    st.sampled_from(["確認", "מחיר", "𝛰"]),
    st.sampled_from(["native", "transition", "unavailable"]),
    st.sampled_from(["open", "blocked", "fixed"]),
)
def test_scope_recovery_dispatch_is_equivalent_and_never_invoked_twice(surface, label, flavor, access):
    from nullion.agent_turn.recovery import _BlockedToolRegistry, _FocusedRecoveryToolRegistry
    from nullion.tools import ToolInvocation, ToolResult

    calls = []

    class Registry:
        def can_invoke_tool(self, name):
            return flavor != "unavailable" and name == "request_tool_scope"

        def invoke(self, call):
            calls.append((call.invocation_id, call.principal_id, call.arguments))
            return ToolResult(call.invocation_id, call.tool_name, "completed", {"available_tools": []})

    registry = Registry()
    if flavor == "transition":
        registry.apply_scope_request = lambda call: (registry.invoke(call), registry)
    available = {"request_tool_scope"}
    call = ToolInvocation("probe", "request_tool_scope", f"{surface}:123", {"source": label})
    for wrapper in (
        _BlockedToolRegistry(registry, available if access == "blocked" else set()),
        _FocusedRecoveryToolRegistry(
            registry, set() if access == "blocked" else available, fixed_scope=access == "fixed"
        ),
    ):
        calls.clear()
        result, after = wrapper.apply_scope_request(call)
        restricted = wrapper._fixed_scope or flavor == "unavailable" or access == "blocked"
        if restricted:
            assert calls == [] and result.status != "completed"
        else:
            assert calls == [("probe", f"{surface}:123", {"source": label})]
            assert result.status == "completed"
        assert after.can_invoke_tool("request_tool_scope") == wrapper.can_invoke_tool("request_tool_scope")


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.booleans(), st.sampled_from(["telegram", "slack", "discord", "web"]))
def test_snapshot_merge_preserves_the_latest_owned_pause(stale, same_time, foreign, surface):
    from datetime import datetime, UTC, timedelta
    from nullion.runtime_persistence import _suspension_merge_value
    from nullion.suspended_turns import SuspendedTurn

    base = SuspendedTurn("κ", f"{surface}:7", None, "✓", None, None, datetime.now(UTC), task_id="τ", group_id="γ")
    live = replace(
        base,
        task_id="τ" if not foreign else "x",
        delegated_group={"tasks": []},
        resume_token={"approval_id": "κ"},
        created_at=base.created_at + timedelta(seconds=not same_time),
    )
    first, second = (base, live) if stale else (live, base)
    assert _suspension_merge_value(first, second) is (first if foreign else live)


@settings(deadline=None)
@given(
    st.lists(st.sampled_from(("completed", "failed", "denied")), min_size=1, max_size=5),
    st.sampled_from(["web", "slack", "discord", "telegram"]),
    st.booleans(),
)
def test_delegated_pause_contains_each_sibling_once_and_only_its_own_arguments(statuses, surface, foreign):
    from datetime import datetime, UTC
    from types import SimpleNamespace
    from nullion.agent_turn.approvals import delegated_pause_rows, delegated_action_ids
    from nullion.suspended_turns import SuspendedTurn
    from nullion.tools import ToolResult

    held = {}
    results = []
    statuses = ["denied", *statuses, "denied"]
    for i, status in enumerate(statuses):
        key = str(i)
        output = {"requires_approval": True, "approval_id": key}
        record = {
            "tool_name": "act",
            "invocation_id": key,
            "status": "denied",
            "output": output,
            "tool_use_id": key,
            "arguments": {"value": i},
        }
        held[key] = SuspendedTurn(
            key,
            f"{surface}:7",
            None,
            "✓",
            None,
            None,
            datetime.now(UTC),
            task_id="τ",
            group_id="γ",
            pending_tool_calls=[record],
        )
        results.append(ToolResult(key, "act", "denied", output))
        if status != "denied":
            results.append(ToolResult(key, "act", status, {}))
    store = SimpleNamespace(get_suspended_turn=held.get)
    if foreign:
        held[key] = replace(held[key], task_id="other")
        with pytest.raises(ValueError):
            delegated_pause_rows(store, held["0"], results, None)
        return
    rows = delegated_pause_rows(store, held["0"], results, None)
    assert [r["status"] for r in rows] == statuses
    assert [r.get("arguments") for r in rows] == [
        {"value": i} if s == "denied" else None for i, s in enumerate(statuses)
    ]
    assert delegated_action_ids(replace(held["0"], pending_tool_calls=rows)) == {("act", "0"): "0"}


@pytest.mark.asyncio
@settings(deadline=None, max_examples=36)
@given(
    st.sampled_from([".txt", ".csv", ".json"]),
    st.sampled_from(["absent", "empty", "valid"]),
    st.booleans(),
    st.booleans(),
)
async def test_interrupted_and_successful_writers_keep_the_same_sealed_siblings(suffix, other, reverse, pending):
    from types import SimpleNamespace
    from nullion.agent_turn.planning import _bind_task_files
    from nullion.deep_agent_runner import _task_files, _recover_interrupted_task
    from nullion.tools import ToolResult
    from nullion.artifacts import artifact_output_descriptor
    from nullion.mini_agent_runner import MiniAgentConfig

    with TemporaryDirectory() as target, pytest.MonkeyPatch.context() as patch:
        root = Path(target)
        patch.setattr("nullion.deep_agent_runner.artifact_root_for_principal", lambda _: root)
        current = task("一", metadata={"required_artifact_kind": suffix[1:]})
        config = MiniAgentConfig("runner", current)
        paths = [root / (s + suffix) for s in ["一", "二"]]
        data = '{"値":27}' if suffix == ".json" else "値\n27\n"
        paths[0].write_text(data)
        if other != "absent":
            paths[1].write_text(data if other == "valid" else "")
        receipts = [
            ToolResult(
                "save",
                "file_write",
                "completed",
                {
                    "artifact_descriptors": [
                        artifact_output_descriptor(p) for p in (reversed(paths) if reverse else paths)
                    ]
                },
            )
        ]
        if pending:
            receipts.append(
                ToolResult("later", "write", "denied", {"approval_id": "pending", "requires_approval": True})
            )
        files = _task_files(config, receipts)
        normal = _bind_task_files(
            current, TaskResult("一", "success", artifacts=files.deliverable, rejected_artifacts=files.rejected)
        )
        partial = await _recover_interrupted_task(
            config, SimpleNamespace(), receipts, asyncio.Queue(), error="中断"
        )
        assert partial and partial.status == "partial"
        if pending:
            assert partial.resume_token["approval_id"] == "pending" and not partial.artifacts
            return
        partial = _bind_task_files(current, partial)
        expected = {str(paths[0])} | ({str(paths[1])} if other == "valid" else set())
        assert set(normal.artifacts) == set(partial.artifacts) == expected
        assert normal.artifact_digests == partial.artifact_digests
        assert (
            normal.rejected_artifacts
            == partial.rejected_artifacts
            == ([] if other == "valid" else [str(paths[1])])
        )
        assert all(Path(p).read_text() == data for p in partial.artifacts)


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.booleans())
def test_sibling_progress_survives_stale_review_and_stale_run_repair(targeted, reverse, active):
    """Write the old snapshot last, as a reviewer still open on a second surface can."""
    from datetime import timedelta
    from nullion.agent_turn.dispatch import _checkpoint_waiters, _restorable_group
    from nullion.approvals import create_approval_request
    from nullion.mini_agent_runs import MiniAgentRun, MiniAgentRunStatus
    from nullion.runtime import reconcile_stale_mini_agent_runs
    from nullion.runtime_persistence import checkpoint_pending_approvals, load_runtime_store, save_runtime_store
    from nullion.runtime_store import RuntimeStore
    from nullion.suspended_turns import SuspendedTurn

    with TemporaryDirectory() as folder:
        db = Path(folder) / "runtime.db"
        owner = RuntimeStore()
        waiting = []
        for name in ("α", "β"):
            action = create_approval_request("web:一", "実行", name)
            key = action.approval_id
            token = {"reason": "approval_required", "approval_id": key, "suspension_id": name}
            job = task(
                name, status=TaskStatus.WAITING_INPUT, result=TaskResult(name, "partial", resume_token=token)
            )
            waiting.append(job)
            owner.add_approval_request(action)
            owner.add_suspended_turn(
                SuspendedTurn(
                    key,
                    job.conversation_id,
                    None,
                    name,
                    None,
                    None,
                    job.created_at,
                    task_id=name,
                    group_id="group",
                    resume_token=token,
                )
            )
        child = task("γ", status=TaskStatus.BLOCKED, deps=("β",))
        group = TaskGroup("group", "web:一", "計画", tasks=[*waiting, child][:: (-1 if reverse else 1)])
        _checkpoint_waiters(owner, group)
        save_runtime_store(owner, db)
        reviewer = load_runtime_store(db)
        first, second = waiting
        key = second.result.resume_token["approval_id"]
        created = owner.get_suspended_turn(key).created_at
        first.status = TaskStatus.RUNNING if active else TaskStatus.COMPLETE
        first.result = None if active else TaskResult(first.task_id, "success", output="✓")
        _checkpoint_waiters(owner, group)
        current = owner.get_suspended_turn(key)
        assert current.group_revision == 2 and current.created_at == created
        _checkpoint_waiters(owner, group)
        assert owner.get_suspended_turn(key) == current
        checkpoint_pending_approvals(owner, db, [key])
        if targeted:
            checkpoint_pending_approvals(reviewer, db, [key])
        else:
            save_runtime_store(reviewer, db)
        disk = load_runtime_store(db)
        assert disk.get_suspended_turn(key) == current
        disk.remove_suspended_turn(
            next(row.approval_id for row in disk.list_suspended_turns() if row.task_id == "α")
        )
        for run_id, status in [
            ("β", MiniAgentRunStatus.WAITING_INPUT),
            ("γ", MiniAgentRunStatus.PENDING),
            ("independent", MiniAgentRunStatus.RUNNING),
        ]:
            disk.add_mini_agent_run(MiniAgentRun(run_id, "group", "続き", status, created))
        repaired = reconcile_stale_mini_agent_runs(disk, now=created + timedelta(days=1))
        assert {r.run_id for r in repaired} == ({"β", "γ", "independent"} if active else {"independent"})
        restored = _restorable_group(disk, current)
        if active:
            assert restored is None
        else:
            assert restored and {t.task_id: t.status for t in restored.tasks} == {
                "α": TaskStatus.COMPLETE,
                "β": TaskStatus.WAITING_INPUT,
                "γ": TaskStatus.BLOCKED,
            }


@settings(deadline=None)
@given(st.sampled_from(["denied", "error", "failed", "success", "完了"]), st.booleans(), st.booleans())
def test_transport_status_and_native_payload_agree(status, error, as_mapping):
    from nullion.execution_outcome import tool_output_failed
    from types import SimpleNamespace

    output = dict(status=status, error="失敗" if error else None)
    assert tool_output_failed(output if as_mapping else SimpleNamespace(**output)) is (
        error or status in {"denied", "error", "failed"}
    )


@settings(deadline=None)
@given(st.sampled_from(["▶", "μ", "投稿"]), st.booleans(), st.booleans(), st.booleans())
def test_shared_html_check_uses_static_body_and_contract(label, script_capable, selector, populated):
    from nullion.artifact_validation import validate_artifact_paths
    from nullion.deep_agent_runner import _task_files
    from nullion.mini_agent_runner import MiniAgentConfig
    from nullion.tools import ToolResult
    from nullion.artifacts import artifact_output_descriptor

    with TemporaryDirectory() as folder, pytest.MonkeyPatch.context() as patch:
        path = Path(folder) / "자료.html"
        patch.setattr("nullion.deep_agent_runner.artifact_root_for_principal", lambda _: path.parent)
        call = "querySelector('#list')" if selector else 'getElementById("list")'
        code = f"document.{call}.innerHTML = '<article>{label}</article>';"
        body = f"<p>{label}</p>" if populated else "<!-- waiting -->"

        def save(markup):
            path.write_text(f'<html><body><section id="list">{body}</section>{markup}</body></html>')

        save(f"<script>{code}</script>")
        job = task(
            label,
            metadata={
                "required_artifact_kind": "html",
                "delivery_contract": {
                    "requires_static_primary_content": not script_capable,
                    "supports_javascript": script_capable,
                },
            },
        )
        written = ToolResult(
            "write", "file_write", "completed", {"artifact_descriptors": [artifact_output_descriptor(path)]}
        )
        accepted = _task_files(MiniAgentConfig("一", job), [written])
        assert bool(accepted.deliverable) == (script_capable or populated)
        assert validate_artifact_paths([str(path)]).ok is populated
        save(f"<code>{code}</code>")
        assert validate_artifact_paths([str(path)]).ok


@pytest.mark.asyncio
@settings(deadline=None, max_examples=12)
@given(st.sampled_from([".xlsx", ".html", ".json"]), st.booleans(), st.booleans())
async def test_interruption_and_normal_completion_exclude_same_bad_files(suffix, replace_bytes, reverse):
    from types import SimpleNamespace
    from nullion.agent_turn.planning import _bind_task_files
    from nullion.artifacts import artifact_output_descriptor
    from nullion.deep_agent_runner import _task_files, _recover_interrupted_task
    from nullion.mini_agent_runner import MiniAgentConfig
    from nullion.tools import ToolResult

    with TemporaryDirectory() as folder, pytest.MonkeyPatch.context() as patch:
        root = Path(folder)
        patch.setattr("nullion.deep_agent_runner.artifact_root_for_principal", lambda _: root)
        job = task("一", metadata={"requires_artifact_delivery": True, "required_artifact_kind": suffix[1:]})
        config = MiniAgentConfig("runner", job, context_in={"expected_rows": 1} if suffix == ".xlsx" else None)
        good, bad = [root / (name + suffix) for name in ("一", "二")]
        if suffix == ".xlsx":
            from openpyxl import Workbook

            book = Workbook()
            book.active.append(["Title"])
            book.save(bad)
            book.active.append(["内容"])
            book.save(good)
        elif suffix == ".html":
            bad.write_text(
                """<html><body><main id="r"></main><script>document.querySelector('#r').innerHTML = '<li>1</li>';</script></body></html>"""
            )
            good.write_text("<!DOCTYPE html><html><body><main><h1>レポート</h1>内容</main></body></html>")
        else:
            good.write_text('{"n":7}')
            bad.write_text('{"n":')
        receipts = [
            ToolResult(
                "capture",
                "file_write",
                "completed",
                {
                    "artifact_descriptors": [
                        artifact_output_descriptor(p) for p in ([good, bad] if reverse else [bad, good])
                    ]
                },
            )
        ]
        files = _task_files(config, receipts)
        interrupted = await _recover_interrupted_task(
            config, SimpleNamespace(), receipts, asyncio.Queue(), error="終了"
        )
        assert files.rejected == interrupted.rejected_artifacts == [str(bad)]
        assert files.deliverable == interrupted.artifacts == [str(good)]
        normal = TaskResult(job.task_id, "success", **files.receipt())
        if replace_bytes:
            good.write_bytes(good.read_bytes() + b"\n")
        for result in (normal, interrupted):
            bound = _bind_task_files(job, result)
            assert bound.artifacts == ([] if replace_bytes else [str(good)])
            assert (bound.artifact_digests or {}) == ({} if replace_bytes else files.digests)


@settings(deadline=None, max_examples=28)
@given(
    st.sampled_from(["必須.json", "選択.json", "変更.json", "cache.json", "予約.sqlite", "秘密.db"]),
    st.booleans(),
    st.booleans(),
    st.booleans(),
)
def test_scheduled_data_exports_require_a_current_selection_format_and_no_state_alias(
    name, selected, requested, mirrored
):
    from nullion.artifact_lifecycle import record_delivery_manifest
    from nullion.cron_delivery import _cron_manifest_paths
    from nullion.tools import ToolResult

    with TemporaryDirectory() as folder:
        path = Path(folder) / "artifacts" / name
        path.parent.mkdir()
        path.write_text('{"dato": 1}')
        output = [str(path)]
        receipts = [ToolResult("export", "file_write", "completed", {"artifact_path": str(path)})]
        record_delivery_manifest(receipts, output if selected else [], candidate_paths=output)
        context = {
            "artifacts": output,
            "tool_results": receipts,
            "required_artifact_extensions": [path.suffix] if requested else [],
        }
        files = _cron_manifest_paths(context, output, {name} if mirrored else set())
        authorized = requested and selected and not mirrored and name in {"必須.json", "選択.json", "変更.json"}
        assert files == (tuple(output) if authorized else ())


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.sampled_from(["積算", "الإيرادات", "Récapitulatif"]))
def test_current_media_proof_only_applies_to_the_selected_version(same_path, reverse, title):
    from nullion.response_fulfillment_contract import selected_media_paths
    from nullion.tools import ToolResult
    from openpyxl import Workbook

    with TemporaryDirectory() as folder:
        source = Path(folder) / (title + ".xlsx")
        replacement = source if same_path else source.with_name("別.xlsx")
        book = Workbook()
        book.active.append(["表"])
        from openpyxl.drawing.image import Image as ExcelImage
        from PIL import Image

        figure = Path(folder) / "fig.png"
        Image.new("RGB", (8, 8), "blue").save(figure)
        if not reverse or not same_path:
            book.save(replacement)
        if reverse or not same_path:
            book.active.add_image(ExcelImage(str(figure)), "B1")
            book.save(source)
        receipts = [
            ToolResult(
                "draft",
                "spreadsheet_create",
                "completed",
                {"artifact_path": str(source), "embedded_images": [str(figure)]},
            ),
            ToolResult(
                "next",
                "spreadsheet_create",
                "completed",
                {"artifact_path": str(replacement), "embedded_images": []},
            ),
        ]
        if reverse:
            receipts.reverse()
        selected = [str(replacement)]
        valid = selected_media_paths(receipts, selected, required_extensions=(".xlsx",))
        assert bool(valid) == (reverse and same_path), (valid, receipts)
